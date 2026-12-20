//! A server started with no extra log layers still logs.
use raphtory_graphql::GraphServer;
use tracing::Level;

#[tokio::test]
async fn a_server_without_extra_log_layers_still_logs() {
    let tmp = tempfile::tempdir().unwrap();
    let server = GraphServer::new(tmp.path().to_path_buf(), None, Default::default())
        .unwrap()
        .start_with_port(0)
        .await
        .unwrap();
    assert!(tracing::enabled!(target: "raphtory", Level::ERROR));
    server.stop().await;
}
