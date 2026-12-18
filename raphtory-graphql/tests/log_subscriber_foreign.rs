//! Its own test binary: it installs the process-wide log subscriber before a server starts.
mod common;

use common::{assert_serving, start_server, Warnings};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::test]
async fn a_server_starts_and_warns_when_another_log_subscriber_is_installed() {
    let warnings = Warnings::default();
    tracing_subscriber::registry().with(warnings.clone()).init();
    let (server, _work_dir) = start_server("DEBUG").await;
    assert_serving(&server).await;
    let said = warnings.all();
    assert!(
        said.iter().any(|w| w.contains("Raphtory did not install")
            && w.contains("log level DEBUG")
            && !w.contains("tracing")),
        "{said:?}"
    );
    server.stop().await;
}
