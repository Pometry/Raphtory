//! A copy of a graph that is stored on disk and served read-only is a copy of its files.

use crate::{
    config::app_config::AppConfigBuilder,
    data::Data,
    model::App,
    test_support::{hash_files, run_query},
};
use async_graphql::dynamic::Schema;
use raphtory::{
    db::api::storage::storage::{Args, Extension, PersistenceStrategy},
    prelude::*,
};
use raphtory_api::core::storage::graph_folder::GraphPaths;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// A hash of every file under `root`, by its path from there.
fn files(root: impl AsRef<Path>) -> BTreeMap<PathBuf, u64> {
    let relative = |path: PathBuf| path.strip_prefix(&root).unwrap().to_path_buf();
    let hashed = hash_files(root.as_ref()).into_iter();
    hashed.map(|(path, hash)| (relative(path), hash)).collect()
}

async fn counts(schema: &Schema, path: &str) -> (u64, u64) {
    let query = format!(r#"{{ graph(path: "{path}") {{ countNodes countEdges }} }}"#);
    let counted = run_query(schema, &query).await;
    assert!(counted.errors.is_empty(), "{:?}", counted.errors);
    let graph = &counted.data.into_json().unwrap()["graph"];
    let count = |field: &str| graph[field].as_u64().unwrap();
    (count("countNodes"), count("countEdges"))
}

#[tokio::test]
async fn a_copy_of_a_read_only_graph_on_disk_has_the_same_files() {
    if !Extension::disk_storage_enabled() {
        eprintln!("skipped: this build keeps graphs in memory, so a copy has no files to keep");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("g");
    let graph = Graph::new();
    for node in 0..50u64 {
        let weight = [("weight", node)];
        graph
            .add_edge(node as i64, node, node + 1, weight, None)
            .unwrap();
    }
    let written = graph.materialize_at_with_config(&source, Args::default());
    written.unwrap().flush().unwrap();

    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    let schema = App::create_schema().data(data).finish().unwrap();
    assert_eq!(counts(&schema, "g").await, (51, 50));
    let written = files(&source);
    assert!(written.len() > 2, "{written:?}");

    let copied = r#"mutation { copyGraph(path: "g", newPath: "c") }"#;
    let copied = run_query(&schema, copied).await;
    assert!(copied.errors.is_empty(), "{:?}", copied.errors);
    let copy = tmp.path().join("c");
    assert_eq!(counts(&schema, "c").await, (51, 50));
    assert_eq!(files(&copy), written);
    assert_eq!(files(&source), written);

    // An overwrite puts the copy in the next data folder of the graph it replaces.
    let copied = r#"mutation { copyGraph(path: "g", newPath: "c", overwrite: true) }"#;
    let copied = run_query(&schema, copied).await;
    assert!(copied.errors.is_empty(), "{:?}", copied.errors);
    assert_eq!(counts(&schema, "c").await, (51, 50));
    assert_eq!(copy.all_versions().unwrap(), vec![1]);
    let (copy, source) = (copy.data_path().unwrap(), source.data_path().unwrap());
    assert_eq!(files(copy), files(source));
}
