# shove

[![ci](https://github.com/zannis/shove/actions/workflows/ci.yml/badge.svg)](https://github.com/zannis/shove/actions/workflows/ci.yml)
[![Latest Version](https://img.shields.io/crates/v/shove.svg)](https://crates.io/crates/shove)
[![Docs](https://docs.rs/shove/badge.svg)](https://docs.rs/shove)
[![License:MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Coverage](https://codecov.io/gh/zannis/shove/branch/main/graph/badge.svg)](https://codecov.io/gh/zannis/shove)
[![Dependencies](https://deps.rs/repo/github/zannis/shove/status.svg)](https://deps.rs/repo/github/zannis/shove)

Type-safe async pub/sub for Rust, with one API over RabbitMQ, AWS SNS+SQS,
NATS JetStream, core NATS, Kafka, Redis/Valkey Streams and an in-process
backend.

Guides: [shove.rs](https://shove.rs). API reference:
[docs.rs/shove](https://docs.rs/shove).

## Features

- **Typed topics.** A topic ties a message type to its queue, retry and
  dead-letter setup. Publishing and handling are checked at compile time.
- **Retries and dead letters.** Backoff through hold queues, retry limits,
  dead-letter queues and handler timeouts.
- **Per-key ordering** with sequenced topics.
- **Consumer groups** that scale with queue depth or consumer lag.
- **Batch consumption** and **broadcast subscriptions**.
- **Codecs:** JSON by default; Protobuf, SBE, raw bytes or your own.

## When to use shove

Use it when several services exchange events through a broker and each would otherwise write its own retries, dead-letter queues, ordering and shutdown handling. If you have one queue, one consumer and little retry logic, use the broker client directly (`lapin`, `rdkafka`, `async-nats`, the AWS SDK or `redis`); shove is built on those. For background jobs with scheduling and stored job state, use a job queue such as `apalis`. More detail: [When to use shove](https://shove.rs/when-to-use).

## Quick start

```sh
cargo add shove --features inmemory
cargo add serde --features derive
cargo add tokio --features macros,rt-multi-thread,signal
```

```rust,no_run
use serde::{Deserialize, Serialize};
use shove::inmemory::{InMemoryConfig, InMemoryConsumerGroupConfig};
use shove::{
    Broker, ConsumerGroupConfig, InMemory, MessageHandler, MessageMetadata, Outcome,
    TopologyBuilder, define_topic,
};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderPlaced {
    order_id: u64,
    amount_cents: u64,
}

define_topic!(
    Orders,
    OrderPlaced,
    TopologyBuilder::new("orders")
        .hold_queue(Duration::from_secs(5))
        .dlq()
        .build()
);

struct RecordOrder;

impl MessageHandler<Orders> for RecordOrder {
    type Context = ();

    async fn handle(&self, order: OrderPlaced, meta: MessageMetadata, _: &()) -> Outcome {
        if order.amount_cents == 0 {
            return Outcome::Reject;
        }
        println!("order {} (retry {})", order.order_id, meta.retry_count);
        Outcome::Ack
    }
}

#[tokio::main]
async fn main() -> Result<(), shove::ShoveError> {
    let broker = Broker::<InMemory>::new(InMemoryConfig::default()).await?;
    broker.topology().declare::<Orders>().await?;

    let publisher = broker.publisher().await?;
    publisher
        .publish::<Orders>(&OrderPlaced { order_id: 1, amount_cents: 4_200 })
        .await?;

    let mut group = broker.consumer_group();
    group
        .register::<Orders, _>(
            ConsumerGroupConfig::new(InMemoryConsumerGroupConfig::new(1..=4)),
            || RecordOrder,
        )
        .await?;

    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let outcome = group.run_until_timeout(shutdown, Duration::from_secs(5)).await;
    std::process::exit(outcome.exit_code());
}
```

To run the same code on a broker, enable its feature and change the marker
type, for example `Broker::<Kafka>`. Setup for each backend is in
[Getting Started](https://shove.rs/getting-started).

## Batch consumption

A batch handler receives up to `max_batch_size` messages per call. A batch is
handed over when it is full or when `max_batch_age` has passed since its first
message. Use it when each call has a fixed cost, such as a database
transaction or an HTTP request.

```rust,ignore
use shove::{BatchConsumerOptions, BatchMessageHandler, MessageMetadata, Outcome};

struct InsertOrders;

impl BatchMessageHandler<Orders> for InsertOrders {
    type Context = ();

    async fn handle_batch(&self, batch: Vec<(OrderPlaced, MessageMetadata)>, _: &()) -> Outcome {
        let ids: Vec<u64> = batch.iter().map(|(order, _)| order.order_id).collect();
        // Write `ids` in one INSERT. Returning Retry redelivers the whole batch.
        Outcome::Ack
    }
}

let options = BatchConsumerOptions::new()
    .with_max_batch_size(500)
    .with_max_batch_age(Duration::from_millis(250));

broker
    .batch_consumer()
    .run::<Orders, _>(InsertOrders, (), options)
    .await?;
```

See [`BatchConsumer`](https://docs.rs/shove/latest/shove/struct.BatchConsumer.html)
for per-message outcomes and backend limits.

## Backends

| Backend              | Feature         | Marker          | Groups | Broadcast | Batch | Autoscaling |
| -------------------- | --------------- | --------------- | :----: | :-------: | :---: | :---------: |
| RabbitMQ             | `rabbitmq`      | `RabbitMq`      | yes    | yes       | yes   | yes         |
| AWS SNS+SQS          | `aws-sns-sqs`   | `Sqs`           | no     | no        | yes   | yes         |
| NATS JetStream       | `nats`          | `NatsJetStream` | yes    | yes       | yes   | yes         |
| Core NATS            | `nats-core`     | `NatsCore`      | no     | yes       | yes   | no          |
| Apache Kafka         | `kafka`         | `Kafka`         | yes    | yes       | yes   | yes         |
| Redis/Valkey Streams | `redis-streams` | `Redis`         | yes    | yes       | yes   | yes         |
| In-process           | `inmemory`      | `InMemory`      | yes    | yes       | yes   | yes         |

Using an unsupported feature on a backend is a compile error. On SQS, run
several independent consumers with `consumer_supervisor()` instead of a group.
Core NATS has no sequenced topics. [Choosing a backend](https://shove.rs/backends/choosing)
compares them in detail.

`NatsJetStream` was called `Nats` before 0.18.0. `Nats` still compiles as a
deprecated alias.

Optional features: `metrics`, `audit`, `protobuf`, `sbe`, `env-config`,
`rabbitmq-transactional`, `pub-aws-sns` (SNS publishing without the SQS
consumer), and for Kafka `kafka-ssl`, `kafka-gssapi`, `kafka-msk-iam`,
`kafka-schema-registry`. See [Codecs](https://shove.rs/concepts/codecs) and
[Environment Configuration](https://shove.rs/ops/env-config).

## Delivery

Queue consumers get at-least-once delivery, so handlers should be idempotent.
Core NATS is at most once: it stores nothing, and a message with no
subscriber is lost. Broadcast subscriptions are best effort, and the
in-process backend keeps messages in memory only.

A handler returns one of:

- `Ack`: the message is done.
- `Retry`: redeliver later, with backoff when the topic declares hold queues.
  Counts toward the retry limit.
- `Reject`: send to the dead-letter queue, or drop it if the topic has none.
- `Defer`: redeliver later without counting toward the retry limit.

[Outcomes & Delivery](https://shove.rs/concepts/outcomes) covers the
exceptions, such as sequenced topics and external NATS streams.

## Performance

![Throughput vs consumer count, per backend](https://raw.githubusercontent.com/zannis/shove/main/docs/public/bench/throughput-vs-consumers-dark.svg)

![Framework overhead per flow, nanoseconds per message](https://raw.githubusercontent.com/zannis/shove/main/docs/public/bench/framework-overhead-dark.svg)

More results are on the [Performance](https://shove.rs/ops/performance) page.
The [benchmark runbook](benches/README.md) explains how to reproduce them.

## Learn more

- [Getting Started](https://shove.rs/getting-started)
- [Core concepts](https://shove.rs/concepts/topics)
- [Guides](https://shove.rs/guides/retries): retries, sequenced delivery,
  consumer groups, observability, exactly-once, shutdown
- [Backends](https://shove.rs/backends/choosing)

## Requirements

- Rust 1.91+ (edition 2024)
- Redis 6.2+ or Valkey, for `redis-streams`

## Maintainer

Built and maintained by [Zannis Kalampoukis](https://zannis.xyz) at
[Synchronicity Labs](https://synchronicitylabs.io).

## License

[MIT](LICENSE)
