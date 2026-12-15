//! Sealed `Backend` trait layer. Binds a backend marker type to its concrete
//! internal implementation types; the public generic wrappers (`Broker<B>`,
//! `Publisher<B>`, etc.) delegate through this.

use crate::error::Result;
use crate::topology::QueueTopology;

pub(crate) mod autoscaler;
pub(crate) mod batch_consumer;
pub(crate) mod broadcast;
pub mod capability;
pub(crate) mod consumer;
#[cfg(any(
    feature = "inmemory",
    feature = "kafka",
    feature = "nats",
    feature = "nats-core",
    feature = "redis-streams"
))]
pub(crate) mod handler_guard;
#[cfg(any(
    feature = "inmemory",
    feature = "kafka",
    feature = "nats",
    feature = "nats-core",
    feature = "redis-streams"
))]
pub(crate) mod invoke;
pub(crate) mod options_inner;
pub(crate) mod publisher;
pub(crate) mod registry;
#[cfg(any(feature = "kafka", feature = "nats", feature = "nats-core"))]
pub(crate) mod shutdown;
pub(crate) mod topology;

pub(crate) use autoscaler::{AutoscalerBackendImpl, QueueStatsProviderImpl};
pub(crate) use batch_consumer::{BatchConsumerImpl, BatchConsumerOptionsInner};
pub(crate) use broadcast::BroadcastImpl;
pub(crate) use consumer::ConsumerImpl;
pub(crate) use options_inner::ConsumerOptionsInner;
pub(crate) use publisher::PublisherImpl;
pub(crate) use registry::RegistryImpl;
pub(crate) use topology::TopologyImpl;

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// Binds a backend marker type to its concrete implementation types.
///
/// Sealed: not implementable outside this crate. The associated-type bounds
/// reference `pub(crate)` traits on purpose — external code can name the
/// associated types but cannot call their methods, which is the intended
/// sealed-behind-`pub(crate)` design.
#[allow(private_interfaces, private_bounds)]
pub trait Backend: sealed::Sealed + Sized + Send + Sync + 'static {
    type Config: Send;

    /// Connection handle. Cheap to clone; shared between publisher,
    /// consumer, and topology declarer. Public so `Broker::from_client`
    /// is possible; the `Backend` trait itself stays sealed.
    type Client: Clone + Send + Sync + 'static;

    type PublisherImpl: PublisherImpl + Clone + Send + Sync + 'static;
    type ConsumerImpl: ConsumerImpl + Clone + Send + Sync + 'static;
    type TopologyImpl: TopologyImpl + Send + Sync + 'static;

    fn connect(config: Self::Config) -> impl Future<Output = Result<Self::Client>> + Send;

    fn make_publisher(
        client: &Self::Client,
    ) -> impl Future<Output = Result<Self::PublisherImpl>> + Send;

    fn make_consumer(client: &Self::Client) -> Self::ConsumerImpl;
    fn make_declarer(client: &Self::Client) -> Self::TopologyImpl;

    /// Graceful shutdown of the underlying connection. Takes `&Self::Client`
    /// (not owned) so it works on an `Arc<Broker<B>>`. Subsequent calls
    /// after close are no-ops.
    fn close(client: &Self::Client) -> impl Future<Output = ()> + Send;

    /// Bounded liveness probe. Returns `Ok(())` iff a single RPC against
    /// the underlying broker completed within `timeout`.
    fn ping(
        client: &Self::Client,
        timeout: std::time::Duration,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Refuses a topology this backend cannot honour, then an explicit
    /// `max_reconnect_attempts` it has no reconnect loop to apply to.
    /// `ConsumerSupervisor::register` and `register_fifo`,
    /// `BroadcastSubscriber::subscribe` and `BatchConsumer::run` call it
    /// before spawning, so skipping `declare()` cannot bypass it.
    /// `ConsumerGroup::register` does not: the only backend that overrides
    /// it, `NatsCore`, has no consumer groups.
    fn check_registration(
        _topology: &QueueTopology,
        _max_reconnect_attempts: Option<u32>,
    ) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod bounds_smoke {
    //! Compile-only assertions that `Backend` and `HasCoordinatedGroups`
    //! keep their intended bounds, plus a per-method exerciser against
    //! every `pub(crate) trait Impl` for the InMemory concrete types.
    //! Does not test behaviour — existence of the body being well-typed
    //! is the test; the monomorphized functions are never called.
    //!
    //! The trait methods themselves keep a narrow `#[allow(dead_code)]`
    //! on the trait declaration until Phase 5+ wires real call sites
    //! through `Broker<B>`/`Publisher<B>`/etc.

    use super::*;
    use crate::backend::capability::{HasAutoscaling, HasCoordinatedGroups};
    // Imports below feed the per-backend `_anchor_*` functions, which are
    // each gated behind their backend's feature flag — so without any
    // backend feature enabled these imports go unused.
    #[cfg(feature = "kafka")]
    #[allow(unused_imports)]
    use crate::backends::kafka::FetchQueueTuning;
    #[allow(unused_imports)]
    use crate::markers::*;
    #[cfg(feature = "kafka-schema-registry")]
    #[allow(unused_imports)]
    use crate::schema_registry::SchemaEnforcement;
    #[allow(unused_imports)]
    use crate::{MessageMetadata, QueueTopology, SupervisorOutcome};
    #[allow(unused_imports)]
    use tokio_util::sync::CancellationToken;

    fn _require_backend<B: Backend>() {
        fn needs_send_sync_static<T: Send + Sync + 'static>() {}
        needs_send_sync_static::<B>();
        needs_send_sync_static::<B::Client>();
        needs_send_sync_static::<B::PublisherImpl>();
        needs_send_sync_static::<B::ConsumerImpl>();
        needs_send_sync_static::<B::TopologyImpl>();
    }

    fn _require_has_autoscaling<B: HasAutoscaling>() {
        fn needs_send_sync_static<T: Send + Sync + 'static>() {}
        needs_send_sync_static::<B::AutoscalerImpl>();
        needs_send_sync_static::<B::QueueStatsImpl>();
    }

    fn _require_has_coordinated_groups<B: HasCoordinatedGroups>() {
        fn needs_default_clone<T: Default + Clone + Send + 'static>() {}
        needs_default_clone::<B::ConsumerGroupConfig>();
    }

    // Anchor the generic assertions to a concrete backend so they fire
    // at compile time instead of only at monomorphization.
    #[cfg(feature = "inmemory")]
    fn _anchor_inmemory() {
        _require_backend::<InMemory>();
        _require_has_autoscaling::<InMemory>();
        _require_has_coordinated_groups::<InMemory>();
    }

    #[cfg(feature = "kafka")]
    fn _anchor_kafka() {
        _require_backend::<Kafka>();
        _require_has_autoscaling::<Kafka>();
        _require_has_coordinated_groups::<Kafka>();
    }

    #[cfg(feature = "nats")]
    fn _anchor_nats() {
        _require_backend::<NatsJetStream>();
        _require_has_autoscaling::<NatsJetStream>();
        _require_has_coordinated_groups::<NatsJetStream>();
    }

    #[cfg(feature = "rabbitmq")]
    fn _anchor_rabbitmq() {
        _require_backend::<RabbitMq>();
        _require_has_autoscaling::<RabbitMq>();
        _require_has_coordinated_groups::<RabbitMq>();
    }

    // NatsCore has neither a coordinated-group primitive nor autoscaling.
    #[cfg(feature = "nats-core")]
    fn _anchor_nats_core() {
        _require_backend::<NatsCore>();
    }

    // SQS deliberately does NOT implement `HasCoordinatedGroups` — its
    // "group" is N parallel independent pollers (covered by
    // `ConsumerSupervisor<Sqs>`).
    #[cfg(feature = "aws-sns-sqs")]
    fn _anchor_sqs() {
        _require_backend::<Sqs>();
        _require_has_autoscaling::<Sqs>();
    }

    // Per-method anchoring: exercise every internal trait method once
    // against a concrete implementor so the methods aren't flagged as
    // `dead_code` before Phase 5+ wires the generic wrappers. These
    // functions are `#[cfg(test)]`-only and never called; their bodies
    // just need to type-check.
    #[cfg(feature = "inmemory")]
    async fn _anchor_publisher_impl(p: &<InMemory as Backend>::PublisherImpl) {
        use crate::topic::Topic;
        struct Dummy;
        impl Topic for Dummy {
            type Message = ();
            type Codec = crate::JsonCodec;
            fn topology() -> &'static QueueTopology {
                unreachable!("anchor only")
            }
        }
        let _ = <_ as PublisherImpl>::publish::<Dummy>(p, &()).await;
        let _ = <_ as PublisherImpl>::publish_with_headers::<Dummy>(
            p,
            &(),
            std::collections::HashMap::new(),
        )
        .await;
        let _ = <_ as PublisherImpl>::publish_batch::<Dummy>(p, &[]).await;
    }

    #[cfg(feature = "inmemory")]
    async fn _anchor_consumer_impl(c: &<InMemory as Backend>::ConsumerImpl) {
        use crate::handler::MessageHandler;
        use crate::outcome::Outcome;
        use crate::topic::{SequencedTopic, Topic};

        struct Dummy;
        impl Topic for Dummy {
            type Message = ();
            type Codec = crate::JsonCodec;
            fn topology() -> &'static QueueTopology {
                unreachable!("anchor only")
            }
        }
        impl SequencedTopic for Dummy {
            fn sequence_key(_m: &Self::Message) -> String {
                unreachable!("anchor only")
            }
        }
        struct DummyHandler;
        impl MessageHandler<Dummy> for DummyHandler {
            type Context = ();
            async fn handle(&self, _m: (), _meta: MessageMetadata, _ctx: &()) -> Outcome {
                Outcome::Ack
            }
        }

        let options = ConsumerOptionsInner {
            max_retries: 0,
            max_reconnect_attempts: None,
            #[cfg(feature = "rabbitmq")]
            hold_queue_timeout: None,
            prefetch_count: 1,
            handler_timeout: None,
            handler_timeout_outcome: None,
            max_pending_per_key: None,
            max_message_size: None,
            shutdown: CancellationToken::new(),
            processing: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            consumer_group: None,
            #[cfg(feature = "kafka")]
            kafka_group_id: None,
            #[cfg(feature = "kafka")]
            kafka_auto_offset_reset: None,
            #[cfg(feature = "kafka")]
            kafka_commit_policy: None,
            #[cfg(feature = "kafka")]
            kafka_fetch_queue: FetchQueueTuning::default(),
            #[cfg(all(feature = "kafka", feature = "test-support"))]
            kafka_max_poll_interval: None,
            #[cfg(all(feature = "kafka", feature = "test-support"))]
            kafka_fence_floor: None,
            broadcast_start: None,
            retry_strategy: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_registry: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_enforcement: SchemaEnforcement::Enforce,
            #[cfg(feature = "kafka-schema-registry")]
            schema_accepted_subjects: None,
            #[cfg(feature = "kafka-schema-registry")]
            schema_message_index: None,
            #[cfg(feature = "rabbitmq-transactional")]
            exactly_once: false,
            #[cfg(feature = "aws-sns-sqs")]
            receive_batch_size: 0,
            #[cfg(feature = "nats")]
            max_ack_pending: None,
        };
        let _ =
            <_ as ConsumerImpl>::run::<Dummy, DummyHandler>(c, DummyHandler, (), options.clone())
                .await;
        let _ = <_ as ConsumerImpl>::run_fifo::<Dummy, DummyHandler>(
            c,
            DummyHandler,
            (),
            options.clone(),
        )
        .await;
        let _ =
            <_ as ConsumerImpl>::run_dlq::<Dummy, DummyHandler>(c, DummyHandler, (), options).await;
    }

    #[cfg(feature = "inmemory")]
    async fn _anchor_topology_impl(t: &<InMemory as Backend>::TopologyImpl) {
        use crate::topic::Topic;
        struct Dummy;
        impl Topic for Dummy {
            type Message = ();
            type Codec = crate::JsonCodec;
            fn topology() -> &'static QueueTopology {
                unreachable!("anchor only")
            }
        }
        let _ = <_ as TopologyImpl>::declare::<Dummy>(t).await;
    }

    #[cfg(feature = "inmemory")]
    async fn _anchor_autoscaler_impl(a: &<InMemory as HasAutoscaling>::AutoscalerImpl) {
        use crate::autoscaler::AutoscalerBackend;
        // Verify that `AutoscalerImpl` exposes the full `AutoscalerBackend`
        // interface through the generic `HasAutoscaling` bound.
        let _ = a.list_groups().await;
    }

    #[cfg(feature = "inmemory")]
    async fn _anchor_stats_impl(s: &<InMemory as HasAutoscaling>::QueueStatsImpl) {
        let _ = <_ as QueueStatsProviderImpl>::snapshot(s, "q").await;
    }

    #[cfg(feature = "inmemory")]
    async fn _anchor_registry_impl(r: &mut <InMemory as HasCoordinatedGroups>::RegistryImpl) {
        use crate::handler::MessageHandler;
        use crate::outcome::Outcome;
        use crate::topic::Topic;

        struct Dummy;
        impl Topic for Dummy {
            type Message = ();
            type Codec = crate::JsonCodec;
            fn topology() -> &'static QueueTopology {
                unreachable!("anchor only")
            }
        }
        struct DummyHandler;
        impl MessageHandler<Dummy> for DummyHandler {
            type Context = ();
            async fn handle(&self, _m: (), _meta: MessageMetadata, _ctx: &()) -> Outcome {
                Outcome::Ack
            }
        }
        let _ = <_ as RegistryImpl>::register::<Dummy, DummyHandler>(
            r,
            <<InMemory as HasCoordinatedGroups>::ConsumerGroupConfig>::default(),
            || DummyHandler,
            (),
        )
        .await;
        let _: CancellationToken = <_ as RegistryImpl>::cancellation_token(r);
    }

    // The `run_until_timeout` consumer of the registry can't be anchored
    // with the same borrowed-registry pattern because the method takes
    // `self` by value. Exercise it against an owned registry in a
    // dedicated anchor.
    #[cfg(feature = "inmemory")]
    async fn _anchor_registry_run_until_timeout(
        r: <InMemory as HasCoordinatedGroups>::RegistryImpl,
    ) {
        let _: SupervisorOutcome =
            <_ as RegistryImpl>::run_until_timeout::<std::future::Pending<()>>(
                r,
                std::future::pending(),
                std::time::Duration::ZERO,
            )
            .await;
    }
}
