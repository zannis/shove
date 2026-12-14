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

    /// Shuts the client down. Returns within a bounded time even while the
    /// server is unreachable: the final drain gets 5 seconds to hand its
    /// command to the connection task, which stops reading commands during an
    /// outage. A drain that misses the bound is logged and abandoned.
    pub async fn shutdown(&self) {
        if !shutdown_core(&self.core).await {
            tracing::warn!(
                "nats client drain incomplete: the client could not hand over its drain command in time"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::nats_common::connection::CLIENT_DRAIN_TIMEOUT;
    use async_nats::connection::State;
    use testcontainers::ImageExt;
    use testcontainers::runners::AsyncRunner;
    use testcontainers_modules::nats::{Nats as NatsContainer, NatsServerCmd};

    #[tokio::test]
    async fn jetstream_client_shutdown_returns_while_the_server_is_down_and_the_command_channel_is_full()
     {
        let container = NatsContainer::default()
            .with_cmd(&NatsServerCmd::default().with_jetstream())
            .start()
            .await
            .expect("start NATS container");
        let host = container.get_host().await.expect("get host");
        let port = container
            .get_host_port_ipv4(4222)
            .await
            .expect("get NATS port");
        let config = NatsConfig::new(format!("nats://{host}:{port}"));
        let client = NatsClient::connect_with_retry(&config, 20)
            .await
            .expect("connect");
        container.stop().await.expect("stop the server");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while client.core.client.connection_state() == State::Connected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the client never noticed the server went away"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let raw = client.core.client.clone();
        let fillers: Vec<_> = (0..70_000)
            .map(|_| {
                let raw = raw.clone();
                tokio::spawn(async move {
                    let _ = raw.publish("fill", "x".into()).await;
                })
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
