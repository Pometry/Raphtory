//! Its own test binary: it installs the process-wide log subscriber before a server starts.
mod common;

use common::{start_server, Warnings};
use raphtory::db::api::storage::storage::Args;
use raphtory_graphql::server::GraphServer;
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::test]
async fn a_server_with_a_log_layer_does_not_start_under_a_subscriber_raphtory_did_not_install() {
    tracing_subscriber::registry().init();
    let work_dir = tempfile::tempdir().unwrap();
    let started = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
        .unwrap()
        .with_log_layer(Warnings::default())
        .start_with_port(0)
        .await;
    let error = started.err().map(|error| error.to_string());
    assert!(
        error.as_ref().is_some_and(|e| e.contains("log subscriber")),
        "{error:?}"
    );

    let (without_layers, _work_dir) = start_server("INFO").await;
    without_layers.stop().await;
}
