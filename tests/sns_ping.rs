#![cfg(feature = "aws-sns-sqs")]

//! Integration tests for `Broker<Sqs>::ping`.

use std::time::Duration;

use shove::sns::{SnsClient, SnsConfig};
use shove::{Broker, ShoveError, Sqs};
#[path = "support/aws_emulator.rs"]
mod aws_emulator;

use aws_emulator::AwsEmulator;

struct TestBroker {
    _emulator: AwsEmulator,
    sns_client: SnsClient,
}

impl TestBroker {
    async fn start() -> Self {
        let emulator = AwsEmulator::start().await;
        let sns_config = SnsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(emulator.endpoint_url().to_string()),
        };
        let sns_client = SnsClient::new(&sns_config).await.expect("create SnsClient");

        Self {
            _emulator: emulator,
            sns_client,
        }
    }

    fn broker(&self) -> Broker<Sqs> {
        Broker::<Sqs>::from_client(self.sns_client.clone())
    }
}

#[tokio::test]
async fn ping_succeeds_against_a_running_emulator() {
    let tb = TestBroker::start().await;
    let broker = tb.broker();
    broker.ping().await.expect("ping should succeed");
}

#[tokio::test]
async fn ping_returns_connection_error_after_close() {
    let tb = TestBroker::start().await;
    let broker = tb.broker();
    broker.close().await;
    let err = broker.ping().await.expect_err("ping after close must fail");
    assert!(
        matches!(err, ShoveError::Connection(_)),
        "expected ShoveError::Connection, got {err:?}"
    );
}

#[tokio::test]
async fn ping_with_timeout_honors_deadline() {
    // Point at 127.0.0.1:1 (refused).
    let sns_config = SnsConfig {
        region: Some("us-east-1".into()),
        endpoint_url: Some("http://127.0.0.1:1".into()),
    };
    // SAFETY: nextest runs each test binary in a separate process; no concurrent
    // env mutation is possible here.
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", "test");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
        std::env::set_var("AWS_REGION", "us-east-1");
    }
    let sns_client = SnsClient::new(&sns_config)
        .await
        .expect("SnsClient::new builds the config; no real handshake yet");
    let broker = Broker::<Sqs>::from_client(sns_client);

    let start = std::time::Instant::now();
    let err = broker
        .ping_with_timeout(Duration::from_millis(500))
        .await
        .expect_err("ping against unreachable endpoint must fail");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, ShoveError::Connection(_)),
        "expected ShoveError::Connection, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "ping_with_timeout(500ms) returned in {elapsed:?}, expected < 3s"
    );
}
