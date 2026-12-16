//! The official AWS Emulator in a container, for every SNS/SQS test, example
//! and the SQS stress binary. Pulled in with `#[path]`.
//!
//! The emulator serves HTTPS only, with a certificate it generates at start.
//! [`AwsEmulator::start`] copies that certificate out and points
//! `SSL_CERT_FILE` at it, which is how the AWS SDK for Rust trusts a private
//! CA. That variable is process-wide, so every caller must own its process:
//! nextest runs each test in its own process, and each example is one. Under
//! `cargo test`, tests in one binary would overwrite each other's CA.
//!
//! Size limits worth knowing before writing a test against it: the emulator
//! holds at most 10,000 messages per queue, and silently drops what an SNS
//! subscription delivers past roughly 8 MiB per queue.

use std::time::Duration;

use testcontainers::core::{BuildImageOptions, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::{AsyncBuilder, AsyncRunner};
use testcontainers::{ContainerAsync, GenericBuildableImage, GenericImage, ImageExt};

/// Must name the package version pinned in `aws-emulator.Dockerfile`.
pub const AWS_EMULATOR_VERSION: &str = "1.0.1288";
const IMAGE: &str = "shove-aws-emulator";
const PORT: u16 = 9297;
const CA_PATH: &str = "/home/emulator/.aws/emulator/9297/ca.pem";

pub struct AwsEmulator {
    container: ContainerAsync<GenericImage>,
    endpoint_url: String,
}

impl AwsEmulator {
    /// Build the image if absent, start a fresh emulator, and configure this
    /// process to reach it: placeholder credentials, `us-east-1`, and the
    /// emulator's CA in `SSL_CERT_FILE`. Call it before building any AWS
    /// client.
    pub async fn start() -> Self {
        let image = GenericBuildableImage::new(IMAGE, AWS_EMULATOR_VERSION)
            .with_dockerfile_string(include_str!("aws-emulator.Dockerfile"))
            .build_image_with(BuildImageOptions::new().with_skip_if_exists(true))
            .await
            .expect("build the AWS Emulator image");
        let container = image
            .with_exposed_port(PORT.tcp())
            .with_wait_for(WaitFor::message_on_stdout("emulator server information"))
            .with_startup_timeout(Duration::from_secs(60))
            .start()
            .await
            .expect("start the AWS Emulator container");
        let port = container
            .get_host_port_ipv4(PORT)
            .await
            .expect("read the AWS Emulator port");

        let mut cat = container
            .exec(ExecCommand::new(["cat", CA_PATH]))
            .await
            .expect("read the AWS Emulator CA");
        let ca = cat.stdout_to_vec().await.expect("read the AWS Emulator CA");
        assert!(!ca.is_empty(), "the AWS Emulator wrote no CA at {CA_PATH}");
        let ca_path = std::env::temp_dir().join(format!(
            "shove-aws-emulator-ca-{}-{port}.pem",
            std::process::id()
        ));
        std::fs::write(&ca_path, ca).expect("write the AWS Emulator CA");

        // SAFETY: before any AWS client exists, in a process this test owns
        // (see the module doc).
        unsafe {
            std::env::set_var("SSL_CERT_FILE", &ca_path);
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
            std::env::set_var("AWS_REGION", "us-east-1");
        }

        Self {
            container,
            endpoint_url: format!("https://127.0.0.1:{port}"),
        }
    }

    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    /// Hand the container to a caller that manages its lifetime itself.
    #[allow(dead_code)]
    pub fn into_container(self) -> ContainerAsync<GenericImage> {
        self.container
    }

    /// The running container, for tests that pause it to simulate an outage.
    #[allow(dead_code)]
    pub fn container(&self) -> &ContainerAsync<GenericImage> {
        &self.container
    }
}
