//! Extension routes must avoid built-in paths and provide their own authentication.

use super::GraphServer;
use crate::config::app_config::AppConfigBuilder;
use poem::{endpoint::make_sync, EndpointExt};
use raphtory::prelude::Args;
use reqwest::StatusCode;
use serde_json::json;
use tempfile::tempdir;

// Enable token checks without issuing a token to the test client.
const PUBLIC_KEY: &str = "MCowBQYDK2VwAyEADdrWr1kTLj+wSHlr45eneXmOjlHo3N1DjLIvDa2ozno=";

#[tokio::test]
async fn startup_rejects_routes_that_shadow_builtin_endpoints() {
    for path in ["/health", "/ready", "/version"] {
        let work_dir = tempdir().unwrap();
        let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_route(path, make_sync(|_| "added").map_to_response().boxed());
        match server.start_with_port(0).await {
            Ok(running) => {
                running.stop().await;
                panic!("{path}: the server started with two routes at one path");
            }
            Err(error) => assert!(error.to_string().contains(path), "{path}: {error}"),
        }
    }
}

#[tokio::test]
async fn an_added_route_takes_no_token_and_ignores_the_base_path() {
    let work_dir = tempdir().unwrap();
    let mut config = AppConfigBuilder::new();
    config
        .with_auth_public_key(Some(PUBLIC_KEY.to_owned()))
        .unwrap()
        .with_require_auth_for_reads(true)
        .with_base_path(Some("/proxy/1736".to_owned()));
    let running = GraphServer::new(
        work_dir.path().to_path_buf(),
        Some(config.build()),
        Args::default(),
    )
    .unwrap()
    .with_route("/added", make_sync(|_| "added").map_to_response().boxed())
    .start_with_port(0)
    .await
    .unwrap();
    let base = format!("http://localhost:{}", running.port());
    let client = reqwest::Client::new();
    // Confirm that the same client cannot read GraphQL without a token.
    let read = json!({ "query": "{ namespaces { list { path } } }" });
    let refused = client.post(&base).json(&read).send().await.unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);

    let added = client.get(format!("{base}/added")).send().await.unwrap();
    assert_eq!(added.status(), StatusCode::OK);
    assert_eq!(added.text().await.unwrap(), "added");
    let under_base = client
        .get(format!("{base}/proxy/1736/added"))
        .send()
        .await
        .unwrap();
    let under_base = under_base.text().await.unwrap();
    assert_ne!(under_base, "added");
    running.stop().await;
}
