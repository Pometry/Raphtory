//! Routes added by a server extension that take a path the server already serves.

use crate::server::GraphServer;
use poem::{endpoint::make_sync, EndpointExt};
use raphtory::prelude::Args;
use tempfile::tempdir;

/// A route added at a path the server serves itself is refused when the server starts, with an
/// error naming the path, rather than taking the server down.
// Fails today: the router panics on the second route at the same path, so `start` panics.
#[tokio::test]
async fn a_route_added_at_a_path_the_server_serves_is_refused_at_start() {
    for path in ["/health", "/ready", "/version"] {
        let work_dir = tempdir().unwrap();
        let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_route(path, make_sync(|_| "added").map_to_response().boxed());
        let started = tokio::spawn(async move { server.start_with_port(0).await }).await;
        match started {
            Err(panicked) => panic!("{path}: the start panicked: {panicked}"),
            Ok(Ok(running)) => {
                running.stop().await;
                panic!("{path}: the server started with two routes at one path");
            }
            Ok(Err(error)) => assert!(error.to_string().contains(path), "{path}: {error}"),
        }
    }
    // the control: a path the server does not serve is taken
    let work_dir = tempdir().unwrap();
    let running = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
        .unwrap()
        .with_route("/added", make_sync(|_| "added").map_to_response().boxed())
        .start_with_port(0)
        .await
        .unwrap();
    let url = format!("http://localhost:{}/added", running.port());
    let answer = reqwest::get(&url).await.unwrap().text().await.unwrap();
    assert_eq!(answer, "added");
    running.stop().await;
}
