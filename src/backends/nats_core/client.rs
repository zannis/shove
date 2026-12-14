use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

use crate::ShoveError;
use crate::backends::nats_common::connection::{
    CoreConnection, NatsConfig, connect_core, connect_core_with_retry, ping_core, shutdown_core,
};
use crate::error::Result;
use crate::metrics::{self, FailReason};

use super::observer::{ConnectionObserver, ConnectionStatus};

const DEFAULT_SUBSCRIPTION_CAPACITY: usize = 65_536;
const CLIENT_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

#[must_use]
#[derive(Debug)]
pub struct NatsCoreConfig {
    pub connection: NatsConfig,
    /// Messages buffered per subscription before the client drops new ones as
    /// slow-consumer discards. Default: `65_536`, the `async-nats` default.
    ///
    /// Dropping a subscription frees every message still buffered in it, after
    /// async-nats closes the channel, so nothing new arrives during cleanup.
    /// Shutdown cost therefore grows with this value. The default frees in
    /// milliseconds; a much larger capacity trades shutdown time for headroom.
    pub subscription_capacity: usize,
}

impl NatsCoreConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            connection: NatsConfig::new(url),
            subscription_capacity: DEFAULT_SUBSCRIPTION_CAPACITY,
        }
    }
}

pub(crate) fn validate_subscription_capacity(capacity: usize) -> Result<()> {
    if capacity == 0 || capacity > Semaphore::MAX_PERMITS {
        return Err(ShoveError::Validation(format!(
            "subscription_capacity must be between 1 and {}, got {capacity}",
            Semaphore::MAX_PERMITS
        )));
    }
    Ok(())
}

/// Counts each slow-consumer drop async-nats reports. Its event names only
/// the subscription id, with no way to map it to a topic, so every drop is
/// counted under `topic="unknown"`.
fn on_event(event: &async_nats::Event) {
    if let async_nats::Event::SlowConsumer(_) = event {
        metrics::record_discarded("unknown", None, FailReason::SlowConsumer);
    }
}

/// The event hook: slow-consumer accounting plus the connection observer.
fn event_hook(
    observer: &Arc<ConnectionObserver>,
) -> impl Fn(&async_nats::Event) + Clone + Send + Sync + 'static {
    let observer = Arc::clone(observer);
    move |event| {
        on_event(event);
        observer.on_event(event);
    }
}

/// Shared by every clone of a client. Dropping the last clone stops the
/// connection observer, which then releases its `async_nats::Client`.
struct ClientOwner {
    observer_token: CancellationToken,
    #[cfg(test)]
    observer_task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for ClientOwner {
    fn drop(&mut self) {
        self.observer_token.cancel();
    }
}

#[derive(Clone)]
pub struct NatsCoreClient {
    core: CoreConnection,
    subscription_capacity: usize,
    observer: Arc<ConnectionObserver>,
    owner: Arc<ClientOwner>,
}

impl NatsCoreClient {
    pub async fn connect(config: &NatsCoreConfig) -> Result<Self> {
        Self::open(config, None).await
    }

    pub async fn connect_with_retry(config: &NatsCoreConfig, max_attempts: u32) -> Result<Self> {
        Self::open(config, Some(max_attempts)).await
    }

    /// Connects once, or up to `max_attempts` times.
    async fn open(config: &NatsCoreConfig, max_attempts: Option<u32>) -> Result<Self> {
        validate_subscription_capacity(config.subscription_capacity)?;
        let observer = Arc::new(ConnectionObserver::new());
        let hook = event_hook(&observer);
        let capacity = Some(config.subscription_capacity);
        let core = match max_attempts {
            None => connect_core(&config.connection, hook, capacity).await?,
            Some(attempts) => {
                connect_core_with_retry(&config.connection, hook, capacity, attempts).await?
            }
        };
        Ok(Self::observed(core, config.subscription_capacity, observer))
    }

    fn observed(
        core: CoreConnection,
        subscription_capacity: usize,
        observer: Arc<ConnectionObserver>,
    ) -> Self {
        let observer_token = CancellationToken::new();
        let _observer_task = observer.start(core.client.clone(), observer_token.clone());
        Self {
            core,
            subscription_capacity,
            observer,
            owner: Arc::new(ClientOwner {
                observer_token,
                #[cfg(test)]
                observer_task: std::sync::Mutex::new(Some(_observer_task)),
            }),
        }
    }

    /// The connection's health, updated on every connection event and at
    /// least once a second. See [`ConnectionStatus`] for what each field
    /// means and how exact it is.
    pub fn connection_status(&self) -> watch::Receiver<ConnectionStatus> {
        self.observer.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn take_observer_task(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.owner
            .observer_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub(crate) fn inner(&self) -> &async_nats::Client {
        &self.core.client
    }

    pub(crate) fn subscription_capacity(&self) -> usize {
        self.subscription_capacity
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.core.shutdown_token.clone()
    }

    pub async fn ping(&self, timeout: Duration) -> Result<()> {
        if self.core.shutdown_token.is_cancelled() {
            return Err(ShoveError::Connection("client is shut down".into()));
        }
        ping_core(&self.core.client, timeout).await
    }

    /// Shuts the client down. Every `connection_status()` receiver then
    /// observes a terminal status: `connected == false` with
    /// `disconnected_since` set to the moment the shutdown began.
    ///
    /// Returns within a bounded time even while the server is unreachable:
    /// the final drain gets 5 seconds to hand its command to the connection
    /// task, which stops reading commands during an outage.
    pub async fn shutdown(&self) {
        self.observer.close(&self.core.client);
        self.owner.observer_token.cancel();
        if !shutdown_core(&self.core, Some(CLIENT_DRAIN_TIMEOUT)).await {
            tracing::warn!(
                "nats core client drain incomplete: the client could not hand over its drain command in time"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn above_max() -> usize {
        Semaphore::MAX_PERMITS
            .checked_add(1)
            .expect("MAX_PERMITS + 1 fits in usize")
    }

    #[test]
    fn subscription_capacity_zero_is_refused() {
        assert!(matches!(
            validate_subscription_capacity(0),
            Err(ShoveError::Validation(_))
        ));
        assert!(validate_subscription_capacity(1).is_ok());
    }

    #[test]
    fn subscription_capacity_above_max_permits_is_refused() {
        assert!(matches!(
            validate_subscription_capacity(above_max()),
            Err(ShoveError::Validation(_))
        ));
        assert!(validate_subscription_capacity(Semaphore::MAX_PERMITS).is_ok());
    }

    #[tokio::test]
    async fn client_shutdown_returns_while_the_server_is_down_and_the_command_channel_is_full() {
        use crate::backends::nats_core::test_support::{connect, start_server, wait_disconnected};

        let server = start_server().await;
        let client = Arc::new(connect(&server.url).await);
        server.container.stop().await.expect("stop the server");
        wait_disconnected(&client).await;

        let raw = client.inner().clone();
        let fillers: Vec<_> = (0..70_000)
            .map(|_| {
                let raw = raw.clone();
                tokio::spawn(async move { raw.publish("fill", "x".into()).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let started = tokio::time::Instant::now();
        let limit = CLIENT_DRAIN_TIMEOUT + Duration::from_secs(1) + Duration::from_millis(500);
        tokio::time::timeout(limit, client.shutdown())
            .await
            .expect("shutdown returns within the drain bound");
        assert!(
            started.elapsed() >= CLIENT_DRAIN_TIMEOUT,
            "drain was not stuck"
        );
        for f in fillers {
            f.abort();
        }
    }
}
