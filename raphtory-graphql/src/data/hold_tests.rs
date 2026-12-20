//! Reads of a graph under a read hold, through GraphQL.

use super::{Data, ReadHold};
use crate::{
    config::app_config::AppConfigBuilder,
    model::App,
    test_support::{run_query, write_versions},
};
use async_graphql::dynamic::Schema;
use parking_lot::Mutex;
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::GraphPaths;
use serde_json::{json, Value};
use std::sync::Arc;
use tempfile::TempDir;

/// `g` with versions 0..=3 (k has 10 + k nodes) and 2 active, `h` with only version 0.
fn read_only_graphs() -> (TempDir, Data) {
    let tmp = TempDir::new().unwrap();
    write_versions(&tmp.path().join("g"), 3, 2);
    write_versions(&tmp.path().join("h"), 0, 0);
    let config = AppConfigBuilder::new()
        .with_cache_read_only(true)
        .with_cache_capacity(8)
        .build();
    let data = Data::new(tmp.path(), &config, Default::default());
    (tmp, data)
}

fn schema(data: &Data) -> Schema {
    App::create_schema().data(data.clone()).finish().unwrap()
}

async fn query(schema: &Schema, query: &str) -> Value {
    serde_json::to_value(run_query(schema, query).await).unwrap()
}

fn code(response: &Value) -> &Value {
    &response["errors"][0]["extensions"]["code"]
}

#[tokio::test]
async fn served_active_keeps_raph_json_meaning() {
    let (_tmp, data) = read_only_graphs();
    // the folder of an older version: the answer is still the active one
    let (pinned, _pin) = data
        .load_filtered_pinned("g", Some(0), None, None)
        .await
        .unwrap();
    let (folder, _) = pinned.into_parts();
    assert_eq!(data.served_active(&folder).await.unwrap(), 2);
}

#[tokio::test]
async fn a_read_hold_serves_the_held_version_and_writes_follow_the_active_one() {
    let (tmp, data) = read_only_graphs();
    let held = Arc::new(Mutex::new(true));
    let holding = held.clone();
    data.work_dir()
        .set_read_hold(move |path, _| (path == "g" && *holding.lock()).then_some(ReadHold::At(1)));
    let schema = schema(&data);

    let read = query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
    assert_eq!(read["data"]["graph"], json!({"countNodes": 11}));
    let served = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(data.served_active(served.folder()).await.unwrap(), 1);
    // Exact reads are not held; reading the active version also caches it.
    for (version, nodes) in [(3, 13), (2, 12)] {
        let exact = data.get_graph_version("g", Some(version)).await.unwrap();
        assert_eq!(exact.graph().count_nodes(), nodes);
    }

    let listed = query(
        &schema,
        r#"{ root { graphs { list { path nodeCount } } } graphMetadata(path: "g") { nodeCount } }"#,
    )
    .await;
    assert_eq!(
        listed["data"]["root"]["graphs"]["list"],
        json!([{"path": "g", "nodeCount": 11}, {"path": "h", "nodeCount": 10}])
    );
    assert_eq!(listed["data"]["graphMetadata"]["nodeCount"], 11);

    let copied = query(
        &schema,
        r#"mutation { copyGraph(path: "g", newPath: "c") }"#,
    )
    .await;
    assert_eq!(copied["errors"], Value::Null, "{copied}");
    let copy = query(&schema, r#"{ graph(path: "c") { countNodes } }"#).await;
    assert_eq!(copy["data"]["graph"]["countNodes"], 11);

    super::data_tests::swap(&data, "g", 3).await.unwrap();
    assert_eq!(tmp.path().join("g").active_version().unwrap(), 3);
    let read = query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
    assert_eq!(read["data"]["graph"]["countNodes"], 11);

    *held.lock() = false;
    let read = query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
    assert_eq!(read["data"]["graph"]["countNodes"], 13);
}

#[tokio::test]
async fn a_hidden_graph_reads_as_missing_and_can_still_be_deleted() {
    let (tmp, data) = read_only_graphs();
    write_versions(&tmp.path().join("ns/k"), 0, 0);
    data.work_dir()
        .set_read_hold(|path, _| (path != "g").then_some(ReadHold::Hidden));
    let schema = schema(&data);

    let missing = query(&schema, r#"{ graph(path: "nope") { countNodes } }"#).await;
    for read in [
        r#"{ graph(path: "h") { countNodes } }"#,
        r#"{ graphMetadata(path: "h") { nodeCount } }"#,
        r#"{ graph(path: "ns/k") { countNodes } }"#,
        r#"mutation { copyGraph(path: "h", newPath: "c") }"#,
    ] {
        let response = query(&schema, read).await;
        assert_eq!(code(&response), code(&missing), "{read}");
        let message = response["errors"][0]["message"].as_str().unwrap();
        assert!(message.ends_with("' does not exist"), "{read}: {message}");
    }
    assert!(!tmp.path().join("c").exists());
    let listed = query(
        &schema,
        r#"{ root { graphs { list { path } } } namespace(path: "ns") { graphs { list { path } } } }"#,
    )
    .await;
    assert_eq!(
        listed["data"]["root"]["graphs"]["list"],
        json!([{"path": "g"}])
    );
    assert_eq!(listed["data"]["namespace"]["graphs"]["list"], json!([]));

    for (mutation, folder) in [
        (r#"mutation { deleteGraph(path: "h") }"#, "h"),
        (r#"mutation { deleteNamespace(path: "ns") }"#, "ns"),
    ] {
        let deleted = query(&schema, mutation).await;
        assert_eq!(deleted["errors"], Value::Null, "{mutation}: {deleted}");
        assert!(!tmp.path().join(folder).exists(), "{mutation}");
    }
}
