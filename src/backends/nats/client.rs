use async_nats::jetstream;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::ShoveError;
use crate::backends::nats_common::connection::{
    CoreConnection, NatsConfig, connect_core, connect_core_with_retry, is_connected_core,
    ping_core, shutdown_core,
};
use crate::error::Result;

#[derive(Clone)]
pub struct NatsClient {
    core: CoreConnection,
    jetstream: jetstream::Context,
}

impl NatsClient {
    pub async fn connect(config: &NatsConfig) -> Result<Self> {
        let core = connect_core(config, |_| {}, None).await?;
        Ok(Self::from_core(core))
    }

    pub async fn connect_with_retry(config: &NatsConfig, max_attempts: u32) -> Result<Self> {
        let core = connect_core_with_retry(config, |_| {}, None, max_attempts).await?;
        Ok(Self::from_core(core))
    }

    fn from_core(core: CoreConnection) -> Self {
        let jetstream = jetstream::new(core.client.clone());
        Self { core, jetstream }
    }

    pub fn jetstream(&self) -> &jetstream::Context {
        &self.jetstream
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.core.shutdown_token.clone()
    }

    pub fn is_connected(&self) -> bool {
        is_connected_core(&self.core)
    }

    /// How many times the client has connected, its first connection
    /// included. It grows by one on every reconnect, before
    /// [`connection_changes`](Self::connection_changes) fires.
    pub(super) fn connections(&self) -> u64 {
        self.core
            .client
            .statistics()
            .connects
            .load(Ordering::Relaxed)
    }

    /// A receiver that changes each time the client connects, its first
    /// connection included, so a reconnect wakes whoever waits on it.
    pub(super) fn connection_changes(&self) -> watch::Receiver<()> {
        self.core.connected.clone()
    }

    pub(super) async fn ping(&self, timeout: Duration) -> Result<()> {
        if self.core.shutdown_token.is_cancelled() {
            return Err(ShoveError::Connection("client is shut down".into()));
        }
        ping_core(&self.core.client, timeout).await
    }

    pub async fn shutdown(&self) {
        shutdown_core(&self.core, None).await;
    }
}
