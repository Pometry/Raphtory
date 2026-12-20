//! Its own test binary: its server installs the process-wide log subscriber.
mod common;

use common::Warnings;
use raphtory::db::api::storage::storage::Args;
use raphtory_graphql::server::GraphServer;

#[tokio::test]
async fn a_log_layer_of_the_first_server_sees_what_its_log_filter_lets_through() {
    let warnings = Warnings::default();
    let work_dir = tempfile::tempdir().unwrap();
    let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
        .unwrap()
        .with_log_layer(warnings.clone())
        .start_with_port(0)
        .await
        .unwrap();
    tracing::warn!(target: "raphtory", "let through");
    tracing::warn!(target: "elsewhere", "filtered out");
    assert!(warnings.has("let through") && !warnings.has("filtered out"));
    server.stop().await;
}
