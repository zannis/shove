use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::ShoveError;
use crate::backends::nats_common::connection::{
    CoreConnection, NatsConfig, connect_core, connect_core_with_retry, ping_core, shutdown_core,
};
use crate::error::Result;
use crate::metrics::{self, FailReason};

const DEFAULT_SUBSCRIPTION_CAPACITY: usize = 65_536;

#[must_use]
#[derive(Debug)]
pub struct NatsCoreConfig {
    pub connection: NatsConfig,
    /// Messages buffered per subscription before the client drops new ones as
    /// slow-consumer discards. Default: `65_536`, the `async-nats` default.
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

#[derive(Clone)]
pub struct NatsCoreClient {
    core: CoreConnection,
    subscription_capacity: usize,
}

impl NatsCoreClient {
    pub async fn connect(config: &NatsCoreConfig) -> Result<Self> {
        validate_subscription_capacity(config.subscription_capacity)?;
        let core = connect_core(
            &config.connection,
            on_event,
            Some(config.subscription_capacity),
        )
        .await?;
        Ok(Self {
            core,
            subscription_capacity: config.subscription_capacity,
        })
    }

    pub async fn connect_with_retry(config: &NatsCoreConfig, max_attempts: u32) -> Result<Self> {
        validate_subscription_capacity(config.subscription_capacity)?;
        let core = connect_core_with_retry(
            &config.connection,
            on_event,
            Some(config.subscription_capacity),
            max_attempts,
        )
        .await?;
        Ok(Self {
            core,
            subscription_capacity: config.subscription_capacity,
        })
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

    pub async fn shutdown(&self) {
        shutdown_core(&self.core).await;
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
}
