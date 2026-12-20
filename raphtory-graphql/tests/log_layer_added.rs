//! Its own test binary: the first server installs the process-wide log subscriber.
mod common;

use common::{start_server, Warnings};
use raphtory::db::api::storage::storage::Args;
use raphtory_graphql::server::GraphServer;

#[tokio::test]
async fn a_log_layer_sees_events_while_its_server_runs_under_an_earlier_servers_logging() {
    let (first, _first_dir) = start_server("INFO").await;
    let warnings = Warnings::default();
    let work_dir = tempfile::tempdir().unwrap();
    let second = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
        .unwrap()
        .with_log_layer(warnings.clone())
        .start_with_port(0)
        .await
        .unwrap();
    tracing::warn!(target: "raphtory", "while running");
    assert!(warnings.has("while running"));

    second.stop().await;
    second.wait().await.unwrap();
    tracing::warn!(target: "raphtory", "after the stop");
    assert!(!warnings.has("after the stop"));
    first.stop().await;
}
