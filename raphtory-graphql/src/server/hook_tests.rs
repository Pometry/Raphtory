//! Routes added by a server extension: one that takes a path the server already serves, and
//! what an added route gets of the server's token checks and base path.

use crate::{config::app_config::AppConfigBuilder, server::GraphServer};
use poem::{endpoint::make_sync, EndpointExt};
use raphtory::prelude::Args;
use reqwest::StatusCode;
use serde_json::json;
use tempfile::tempdir;

/// A public key of the tests: tokens are checked, and none signed by it is sent here.
const PUBLIC_KEY: &str = "MCowBQYDK2VwAyEADdrWr1kTLj+wSHlr45eneXmOjlHo3N1DjLIvDa2ozno=";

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

/// A route added with `with_route` is served as it is: it answers a request that carries no
/// token on a server that wants one for every read, and it is served at its own path, not under
/// the server's base path.
#[tokio::test]
async fn an_added_route_takes_no_token_and_ignores_the_base_path() {
    let work_dir = tempdir().unwrap();
    let mut config = AppConfigBuilder::new();
    config
        .with_auth_public_key(Some(PUBLIC_KEY.to_owned()))
        .unwrap()
        .with_require_auth_for_reads(true)
        .with_base_path(Some("/proxy/1736".to_owned()));
    let running = GraphServer::new(work_dir.path().to_path_buf(), Some(config.build()), Args::default())
        .unwrap()
        .with_route("/added", make_sync(|_| "added").map_to_response().boxed())
        .start_with_port(0)
        .await
        .unwrap();
    let base = format!("http://localhost:{}", running.port());
    let client = reqwest::Client::new();
    // the control: a GraphQL read with no token is refused
    let read = json!({ "query": "{ namespaces { list { path } } }" });
    let refused = client.post(&base).json(&read).send().await.unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);

    let added = client.get(format!("{base}/added")).send().await.unwrap();
    assert_eq!(added.status(), StatusCode::OK);
    assert_eq!(added.text().await.unwrap(), "added");
    let under_base = client.get(format!("{base}/proxy/1736/added")).send().await.unwrap();
    let under_base = under_base.text().await.unwrap();
    assert_ne!(under_base, "added");
    running.stop().await;
}

/// The doc of `with_route` says what an added route does not get: the token checks and the
/// base path.
// Fails today: it says only that the endpoint is served at the path, beside the server's own
// routes.
#[test]
fn with_route_says_an_added_route_takes_no_token_and_ignores_the_base_path() {
    let source = include_str!("../server.rs");
    let at = source.find("pub fn with_route").unwrap();
    let doc_start = source[..at].rfind("\n\n").unwrap();
    let doc = source[doc_start..at].to_lowercase();
    assert!(doc.contains("token"), "no word of the token checks: {doc}");
    assert!(doc.contains("base path"), "no word of the base path: {doc}");
}
