//! Backend marker types. One zero-sized struct per backend, each under
//! the existing Cargo feature.

#[cfg(feature = "kafka")]
#[cfg_attr(docsrs, doc(cfg(feature = "kafka")))]
pub struct Kafka;

/// NATS JetStream backend marker.
#[cfg(feature = "nats")]
#[cfg_attr(docsrs, doc(cfg(feature = "nats")))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NatsJetStream;

#[cfg(feature = "nats")]
#[deprecated(
    since = "0.18.0",
    note = "renamed to `NatsJetStream`; `NatsCore` is the core-NATS (no JetStream) backend"
)]
pub type Nats = NatsJetStream;

#[cfg(feature = "nats")]
#[deprecated(
    since = "0.18.0",
    note = "renamed to `NatsJetStream`; `NatsCore` is the core-NATS (no JetStream) backend"
)]
#[allow(non_upper_case_globals)]
pub const Nats: NatsJetStream = NatsJetStream;

/// Core NATS backend marker: NATS without JetStream, at most once.
///
/// Registering a consumer, broadcast subscriber or batch consumer returns once
/// its task is spawned, not once the server has installed the subscription.
/// Messages published before then are not delivered to it (at-most-once, like
/// every tail-start subscription), so an application that needs the first
/// messages should re-sync after startup.
///
/// A topic subscribes to its queue name unless
/// [`TopologyBuilder::nats_subjects`](crate::TopologyBuilder::nats_subjects)
/// sets exactly one subject, which may contain `*` or `>`. The queue name
/// stays the queue group and the base of the DLQ name. A topic whose subject
/// has a wildcard cannot be published to.
///
/// Core NATS has no coordinated-group primitive, so competing consumers run
/// through `Broker<NatsCore>::consumer_supervisor()` as one core queue
/// group, and `consumer_group()` does not exist. The server keeps no backlog,
/// so there is nothing for queue stats or an autoscaler to read, and
/// `NatsCore` does not implement
/// [`HasAutoscaling`](crate::backend::capability::HasAutoscaling). Each
/// `compile_fail` doctest below pins one missing method: if someone adds the
/// capability, it starts compiling and fails the build.
///
/// ```compile_fail
/// # #[cfg(feature = "nats-core")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, NatsCore};
/// use shove::nats_core::NatsCoreConfig;
///
/// let broker = Broker::<NatsCore>::new(NatsCoreConfig::new("nats://localhost:4222")).await?;
/// // error: no method named `consumer_group` for `Broker<NatsCore>`
/// let _ = broker.consumer_group();
/// # Ok(())
/// # }
/// ```
///
/// ```compile_fail
/// # #[cfg(feature = "nats-core")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, NatsCore};
/// use shove::nats_core::NatsCoreConfig;
///
/// let broker = Broker::<NatsCore>::new(NatsCoreConfig::new("nats://localhost:4222")).await?;
/// // error: no method named `autoscaler` for `Broker<NatsCore>`
/// let _ = broker.autoscaler();
/// # Ok(())
/// # }
/// ```
///
/// ```compile_fail
/// # #[cfg(feature = "nats-core")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, NatsCore};
/// use shove::nats_core::NatsCoreConfig;
///
/// let broker = Broker::<NatsCore>::new(NatsCoreConfig::new("nats://localhost:4222")).await?;
/// // error: no method named `queue_stats_provider` for `Broker<NatsCore>`
/// let _ = broker.queue_stats_provider();
/// # Ok(())
/// # }
/// ```
///
/// The control for the three tests above: byte-identical except for the final
/// method, which `Broker<NatsCore>` *does* have, so each failure above is
/// pinned to its missing capability and not to rotted imports.
///
/// ```rust,no_run
/// # #[cfg(feature = "nats-core")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, NatsCore};
/// use shove::nats_core::NatsCoreConfig;
///
/// let broker = Broker::<NatsCore>::new(NatsCoreConfig::new("nats://localhost:4222")).await?;
/// // The supported path for NatsCore: one core queue group.
/// let _ = broker.consumer_supervisor();
/// # Ok(())
/// # }
/// ```
///
/// The autoscaler and queue-stats factories live on `HasAutoscaling`, so they
/// are out of reach below `Broker` too: calling one on the marker directly
/// does not compile.
///
/// ```compile_fail
/// # #[cfg(feature = "nats-core")]
/// # fn _x(client: &<shove::NatsCore as shove::Backend>::Client) {
/// use shove::{Backend, HasAutoscaling, NatsCore as B};
///
/// // error: no `make_autoscaler` on `NatsCore`, which lacks `HasAutoscaling`
/// let _ = B::make_autoscaler(client);
/// # }
/// ```
///
/// Its control, identical except for the marker and the comment:
///
/// ```rust,no_run
/// # #[cfg(all(feature = "nats-core", feature = "inmemory"))]
/// # fn _x(client: &<shove::InMemory as shove::Backend>::Client) {
/// use shove::{Backend, HasAutoscaling, InMemory as B};
///
/// // compiles: `InMemory` has `HasAutoscaling`
/// let _ = B::make_autoscaler(client);
/// # }
/// ```
#[cfg(feature = "nats-core")]
#[cfg_attr(docsrs, doc(cfg(feature = "nats-core")))]
pub struct NatsCore;

#[cfg(feature = "rabbitmq")]
#[cfg_attr(docsrs, doc(cfg(feature = "rabbitmq")))]
pub struct RabbitMq;

/// AWS SQS backend marker.
///
/// SQS has no broker-level coordinated-group primitive — N consumers
/// polling one queue is independent polling, covered by
/// `Broker<Sqs>::consumer_supervisor()`. The `compile_fail` doctest below
/// pins that property: if someone ever adds
/// `impl HasCoordinatedGroups for Sqs`, this doctest starts compiling and
/// fails the build.
///
/// ```compile_fail
/// # #[cfg(feature = "aws-sns-sqs")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, Sqs};
/// use shove::sns::SnsConfig;
///
/// let broker = Broker::<Sqs>::new(SnsConfig {
///     region: None,
///     endpoint_url: None,
/// }).await?;
/// // error: no method named `consumer_group` for `Broker<Sqs>`
/// let _ = broker.consumer_group();
/// # Ok(())
/// # }
/// ```
///
/// SQS likewise has no ephemeral per-instance subscription: per-pod fan-out
/// would mean creating and deleting a real queue plus an SNS subscription per
/// process, and a leaked queue costs money for as long as nobody notices. So
/// `Sqs` does not implement
/// [`HasBroadcast`](crate::backend::capability::HasBroadcast) either, and
/// `broadcast_subscriber()` is a compile error rather than a lossy
/// approximation:
///
/// ```compile_fail
/// # #[cfg(feature = "aws-sns-sqs")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, Sqs};
/// use shove::sns::SnsConfig;
///
/// let broker = Broker::<Sqs>::new(SnsConfig {
///     region: None,
///     endpoint_url: None,
/// }).await?;
/// // error: no method named `broadcast_subscriber` for `Broker<Sqs>`
/// let _ = broker.broadcast_subscriber();
/// # Ok(())
/// # }
/// ```
///
/// Unlike the two capabilities above, SQS **does** implement batch
/// consumption — see
/// [`HasBatchConsumption`](crate::backend::capability::HasBatchConsumption)
/// for the authoritative list. `Broker::<Sqs>::batch_consumer()` compiles
/// and runs, with a hard 10-message cap enforced at consumer startup:
/// SQS's `ReceiveMessage`, `DeleteMessageBatch` and
/// `ChangeMessageVisibilityBatch` calls all cap out at 10 entries, so
/// `max_batch_size > 10` — including this crate's cross-backend default of
/// 500 — is rejected with a
/// [`ShoveError::Validation`](crate::error::ShoveError::Validation) rather
/// than silently clamped down to a 10-message consumer nobody asked for:
///
/// ```rust,no_run
/// # #[cfg(feature = "aws-sns-sqs")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{BatchConsumerOptions, Broker, Sqs};
/// use shove::sns::SnsConfig;
///
/// let broker = Broker::<Sqs>::new(SnsConfig {
///     region: None,
///     endpoint_url: None,
/// }).await?;
/// let _ = broker.batch_consumer();
/// // SQS's hard cap — see `HasBatchConsumption`'s doc for the full contract.
/// let _ = BatchConsumerOptions::<Sqs>::new().with_max_batch_size(10);
/// # Ok(())
/// # }
/// ```
///
/// The control for the two compile-time tests above. A `compile_fail`
/// doctest passes on *any*
/// compile error (see the note on [`NotSequenced`](crate::topic::NotSequenced)),
/// so on its own each would keep passing if the imports rotted or `SnsConfig`
/// changed shape — it would have become a typo test asserting nothing about
/// capabilities. This twin is byte-identical except for the final method, which
/// `Broker<Sqs>` *does* have. It compiling is what pins each failure above to
/// its missing capability trait and nothing else.
///
/// ```rust,no_run
/// # #[cfg(feature = "aws-sns-sqs")]
/// # async fn _x() -> shove::error::Result<()> {
/// use shove::{Broker, Sqs};
/// use shove::sns::SnsConfig;
///
/// let broker = Broker::<Sqs>::new(SnsConfig {
///     region: None,
///     endpoint_url: None,
/// }).await?;
/// // The supported path for SQS: N independent pollers, not a fan-out.
/// let _ = broker.consumer_supervisor();
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "aws-sns-sqs")]
#[cfg_attr(docsrs, doc(cfg(feature = "aws-sns-sqs")))]
pub struct Sqs;

#[cfg(feature = "inmemory")]
#[cfg_attr(docsrs, doc(cfg(feature = "inmemory")))]
pub struct InMemory;

#[cfg(feature = "redis-streams")]
#[cfg_attr(docsrs, doc(cfg(feature = "redis-streams")))]
pub struct Redis;
