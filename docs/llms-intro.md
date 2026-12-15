shove is a Rust crate (MIT) for type-safe async pub/sub on Tokio. A topic is defined once as a Rust type; its queues, retry hold queues and dead-letter queue derive from that type, and the same topic and handler code runs on any of seven backends. Delivery is at least once on every backend except Core NATS, which is at most once.

What it provides: retries with escalating backoff, dead-letter routing, retry budgets and handler timeouts; strict per-key ordering (sequenced topics); consumer groups that autoscale on queue depth or consumer lag; broadcast subscriptions; batch consumption; pluggable codecs (JSON, Protobuf, SBE, raw bytes); audit logging, metrics and graceful shutdown with exit codes.

Each backend is a Cargo feature: `rabbitmq`, `aws-sns-sqs`, `nats` (JetStream), `nats-core`, `kafka`, `redis-streams` (Redis or Valkey), `inmemory`. Start with `cargo add shove --features inmemory`, which needs no broker. Requires Rust 1.91+ (edition 2024).

- Crate: https://crates.io/crates/shove
- API reference: https://docs.rs/shove
- Source: https://github.com/zannis/shove
- Every page in one file: https://shove.rs/llms-full.txt
