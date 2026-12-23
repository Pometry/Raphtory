//! Its own test binary: the first server installs the process-wide log subscriber.
mod common;

use common::Warnings;
use raphtory::db::api::storage::storage::Args;
use raphtory_graphql::{config::app_config::AppConfigBuilder, server::GraphServer};
use tracing::Level;

#[tokio::test]
async fn a_log_source_added_with_a_layer_is_logged_while_its_server_runs() {
    let warnings = Warnings::default();
    let work_dir = tempfile::tempdir().unwrap();
    let config = AppConfigBuilder::new()
        .with_log_level("ERROR".to_owned())
        .build();
    let server = GraphServer::new(work_dir.path().to_path_buf(), Some(config), Args::default())
        .unwrap()
        .with_log_layer(warnings.clone())
        .with_log_source("some_library", Level::WARN)
        .start_with_port(0)
        .await
        .unwrap();
    tracing::warn!(target: "some_library::part", "from the added source");
    tracing::warn!(target: "another_library", "from a source not added");
    tracing::warn!(target: "raphtory", "below the log level");
    assert_eq!(warnings.all(), ["from the added source"]);

    server.stop().await;
    server.wait().await.unwrap();
    tracing::warn!(target: "some_library", "after the stop");
    assert_eq!(warnings.all(), ["from the added source"]);
}
