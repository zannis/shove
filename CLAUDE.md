# CLAUDE.md — agent orientation for `shove`

This file orients an agent (or a new contributor) to the `shove` crate. For the
human build/test/lint workflow see [`CONTRIBUTING.md`](./CONTRIBUTING.md).

## What this is

`shove` is a type-safe, async pub/sub library over six message backends. The
entire public surface hangs off a single generic `Broker<B>`: you parameterize
it with a backend marker type `B`, and one consistent API (publish, consume,
consumer groups, broadcast, topology, autoscaling) works across every backend.

## Architecture map

- **Generic layer** lives directly in `src/`: `broker.rs`, `publisher.rs`,
  `consumer.rs`, `consumer_group.rs`, `consumer_supervisor.rs`, `broadcast.rs`,
  `batch_consumer.rs`, `autoscaler.rs`, `topology.rs`, `topology_declarer.rs`.
  These are backend-agnostic wrappers around `Broker<B>`.
- **Per-backend implementations** live in `src/backends/<name>/`. Each backend
  has the same file layout: `backend.rs`, `client.rs`, `consumer.rs`,
  `consumer_group.rs`, `publisher.rs`, `topology.rs`, `autoscaler.rs`, plus
  `constants.rs`/`headers.rs`. NATS, NatsCore and Redis put their ephemeral broadcast
  loop in a `broadcast.rs`; Kafka, RabbitMQ and InMemory keep theirs in
  `consumer.rs`.
  NatsCore is the exception: it implements neither `HasCoordinatedGroups` nor
  `HasAutoscaling`, so it has neither `consumer_group.rs` nor `autoscaler.rs`.
  It has no `constants.rs`/`headers.rs` and adds `session.rs` (the
  subscription lifecycle and shutdown deadline), `guards.rs` (abort-safe discard
  accounting), `observer.rs` (`ConnectionStatus` and the connection metrics) and
  `batch.rs`.
- The **sealed `Backend` trait** (`src/backend/mod.rs`) binds, for each marker
  type, that backend's client / publisher / consumer / topology / registry
  types. Being sealed means external crates cannot add backends. The one
  registration hook is `Backend::check_registration`, which validates a topology
  and the reconnect limit together; NatsCore uses it to refuse what core NATS
  cannot honour. The autoscaler and queue-stats types and factories live on
  `HasAutoscaling`, not on `Backend`.

### Backends, feature flags, marker types

| Backend | Feature flag | Marker type | Directory under `src/backends/` |
|---|---|---|---|
| RabbitMQ | `rabbitmq` | `RabbitMq` | `rabbitmq` |
| AWS SNS+SQS | `aws-sns-sqs` (publisher-only: `pub-aws-sns`) | `Sqs` | `sns` |
| NATS JetStream | `nats` | `NatsJetStream` | `nats` |
| Core NATS (no JetStream; at most once) | `nats-core` | `NatsCore` | `nats_core` |
| Apache Kafka | `kafka` (+ `kafka-ssl`, `kafka-msk-iam`, `kafka-schema-registry`) | `Kafka` | `kafka` |
| Redis/Valkey Streams | `redis-streams` | `Redis` | `redis` |
| In-process | `inmemory` | `InMemory` | `inmemory` |

The directory is not always the marker type lowercased: the `Sqs` backend lives in
`src/backends/sns/`, because the crate models SNS-publish plus SQS-consume as one
backend. There is no `src/backends/sqs/`.

Other add-on features: `audit`, `metrics`, `protobuf`, `rabbitmq-transactional`.

## Capability gating

Four traits in `src/backend/capability.rs` gate a public entry point to the
backends that have the underlying broker primitive. SQS implements only
`HasBatchConsumption` and `HasAutoscaling`; the other two are compile errors on
`Broker<Sqs>` rather than runtime surprises. NatsCore implements only
`HasBroadcast` and `HasBatchConsumption`.

- `HasCoordinatedGroups` gates `Broker::consumer_group`. Kafka, RabbitMQ, NATS,
  InMemory and Redis implement it; SQS instead uses `ConsumerSupervisor`
  (`src/consumer_supervisor.rs`), which is N parallel independent pollers.
- `HasBroadcast` gates `Broker::broadcast_subscriber` — each process gets its
  own ephemeral subscription, so every instance receives every message. Kafka,
  RabbitMQ, NATS, NatsCore, InMemory and Redis implement it. SQS is excluded
  **permanently**, not pending: per-process fan-out there needs a real queue
  plus an SNS subscription whose lifecycle shove does not manage, and a leaked
  queue costs money forever.
- `HasBatchConsumption` gates `Broker::batch_consumer` /
  `BatchConsumer<B>::run`. The primitive exists for **handler amortisation**
  (one flush per N messages instead of one call per message), nothing else;
  per-backend size caps live in the trait's own doc.
- `HasAutoscaling` gates `Broker::autoscaler` / `Broker::queue_stats_provider`
  (and the queue-depth sampler). Every backend implements it except NatsCore,
  whose server keeps no backlog to read.

The trait's own doc comment is the authoritative per-backend list — update it
there rather than restating the table in a third place.

## Where things live

- **Typed-topic macros** `define_topic!` / `define_sequenced_topic!` — in
  `src/macros.rs` (re-exported from `src/lib.rs`).
- **Outcome / retry semantics** — `src/outcome.rs` (the `Outcome` enum:
  `Ack` / `Retry` / `Reject` / `Defer`) and `src/retry.rs`.
- **Per-backend retry/DLQ routing** — each backend's
  `src/backends/<name>/consumer.rs::route_outcome`. This is where a
  delivery-semantics decision is turned into ack/commit/publish/DLQ mechanics.
  Two backends split the mechanics out into a helper module the routing calls
  into — `src/backends/rabbitmq/router.rs` and `src/backends/sns/router.rs` —
  so a routing change there means both files, not just `consumer.rs`.
- **NatsCore retry/DLQ routing** — `src/backends/nats_core/consumer.rs::route_outcome`.
  Delivery is at most once and `Retry`/`Defer` run in process, so this one
  differs from the broker-mediated backends by design.
- **Kafka sequenced (FIFO) settling** — `src/backends/kafka/consumer.rs`:
  `FifoLoop::handle` retries in place and `FifoLoop::dead_letter` publishes
  the dead letter and settles its discard, with the commits in
  `FifoState::settle` / `FifoState::commit_due`. It does **not** go through
  `route_outcome`, so a retry/DLQ fix applied to Kafka's `route_outcome`
  still misses the sequenced loop.
- **Broadcast outcome settling** — `src/backend/broadcast.rs::settle_broadcast_outcome`,
  shared by the Kafka, NATS, NatsCore and Redis broadcast loops. It does **not** go
  through `route_outcome`, so a retry/discard fix applied to every backend's
  `route_outcome` still misses broadcast. RabbitMQ settles broadcast through
  its own router (an AMQP delivery must be nacked on the channel it arrived
  on), and InMemory reuses its own `route_outcome` over a private buffer.
- **Batch consumption / settlement** — `src/backend/batch_consumer.rs`: the
  classifier every backend's batch flush routes an `Outcome` through, plus the
  panic/timeout invariant surface (`invoke_batch_handler`) shared by every
  `HasBatchConsumption` backend. Kafka's *single-message* reject path, whose
  commit runs synchronously on its own thread, also imports this module's
  deferred-settlement machinery (`TerminalDiscard`, `RejectSettlement`,
  `reject_settlement`) — not only its batch path — and so does its sequenced
  loop's `FifoLoop::dead_letter`, so a cleanup narrowing that trio's gate must
  check both of those callers first, per the module's own doc comment.

## Build / test / lint commands

- **Fast path** (no Docker, no secrets): `cargo nextest run --no-default-features`
  runs the lib unit tests plus the feature-free integration targets, among
  them `tests/chartgen.rs` (the benchmark chart generator, including the
  byte-compare of the committed SVGs against the committed results document).
  `default = []` in `Cargo.toml`, and every in-memory test file is gated on
  `feature = "inmemory"`, so under this flag the backend test binaries compile
  empty and report green having run nothing. (CI's `check` job uses
  `cargo test --no-default-features` — the same set; this repo's convention is
  `cargo nextest run`.)
- **Benchmarks**: `scripts/bench.sh <backend>` runs the pinned matrix for one
  backend into `benches/results/bench-results.json`, and `scripts/bench.sh
  charts` regenerates the SVGs and runs the byte-compare test. The runbook is
  `benches/README.md`; the matrix lives only in the script's `MATRIX` array.
  The consume flows are measured two ways, and every row and failure of
  those flows records which (`method`): a **drain** (`--drain-messages`), the
  corpus published before any consumer starts and the rate measured from the
  readiness barrier to nine tenths consumed with no producer in the window,
  which is the throughput ceiling the charts publish; and the **offered-load
  ladder** (`--load-rates`), a paced producer holding a rate while the
  consumers run, which is where the dispatch-latency percentiles come from.
  A drain row carries a `drain` account, a rung a `load` account, and on
  neither is `throughput_msg_per_sec` a corpus over a whole drain.
- **In-memory tests, still Docker-free**:
  `cargo nextest run --features inmemory,metrics,sbe,env-config` — the CI
  `coverage` matrix's `inmemory` feature set (authoritative copy in
  `.github/workflows/ci.yml`). `metrics` and `env-config` are load-bearing:
  the `tests/metrics_inmemory_*.rs` and env-schema tests are gated on them
  and compile to zero tests without them.
- **Integration tests** require Docker (real brokers via `testcontainers`) and
  no secrets. The SNS/SQS tests run against the official AWS Emulator in a
  container, built on first use from the pinned, checksummed
  `tests/support/aws-emulator.Dockerfile` through the shared fixture
  `tests/support/aws_emulator.rs`; no AWS account or token is needed. The
  fixture points `SSL_CERT_FILE` at each emulator's per-run certificate, so
  those tests must run under `cargo nextest run` (one process per test). The
  emulator holds at most 10 000 messages per queue and drops SNS deliveries
  past about 8 MiB per queue: keep test corpora well under both. The MSK-IAM
  tests set their own dummy AWS credentials, so no suite needs a secret or `.env`. See
  `CONTRIBUTING.md` for per-backend feature sets.
- **Lint gates CI enforces**:
  - `cargo fmt -- --check`
  - `cargo clippy --all-features --all-targets -- -D warnings`
  - `cargo clippy --no-default-features --all-targets -- -D warnings`
  - `cargo clippy --lib --no-default-features --features <set> -- -D warnings`
    for each single-backend feature set (the `feature-lint` job). The two gates
    above can both be clean while one of these is not: an item whose callers
    are all behind a feature gate that set does not enable is dead code there
    and nowhere else.
- **Never** run tests with plain `cargo test` if you can use `cargo nextest run`;
  do not pass `-q`/`--quiet` to `nextest` (it rejects it).

## Conventions for changes

- **Cross-backend consistency**: a delivery-semantics bug (retry boundary, DLQ
  routing, defer handling) usually must be fixed in **all** backends'
  `route_outcome`, not just one. The git history shows recurring
  "cross-backend consistency" commits because a fix landed in one backend and
  was missed in the others. When you touch retry/DLQ logic, check every backend
  — and the three settling paths above that bypass `route_outcome`: broadcast
  (`settle_broadcast_outcome`), batch (`settle_batch_outcome` plus each
  backend's own batch-flush arms) and Kafka FIFO (`FifoLoop::handle` /
  `FifoLoop::dead_letter`).
- **Pre-handler drops count toward `messages_discarded_total`**: a message
  dropped before the handler (oversize, undecodable, batch-accumulation drop)
  settles a discard under the same rules as a post-handler terminal outcome —
  via `metrics::record_terminal` / `pending_discard`, confirmed only against a
  broker-acknowledged retirement, counted iff the message is truly gone, by
  the per-backend rule `record_terminal`'s doc in `src/metrics.rs` states. A
  batch path parks its drops and settles them on the flush's commit result.
  New consume paths (including the batch ports) wire this from day one; the
  per-backend completeness statement in `src/metrics.rs` (`record_terminal`'s
  doc) is authoritative and must stay accurate.
- **Conventional Commits** for commit messages. No CHANGELOG — releases are
  `release: vX.Y.Z` commits.
- Do **not** add `Co-Authored-By` trailers to commits.
