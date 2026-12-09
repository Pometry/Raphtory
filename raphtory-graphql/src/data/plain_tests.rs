//! A server with none of the hooks a cluster sets: its writes and reads are as before them.

use super::{data_tests::overwrite, GraphWrite};
use crate::test_support::{run_query, setup_with_graphs};
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::GraphPaths;

/// Without the hooks no write is gated, no read is held back from the active version, no
/// version is live and an overwrite keeps nothing: a single server creates, updates, reads and
/// overwrites a graph as it did before them.
#[tokio::test]
async fn a_server_without_the_cluster_hooks_writes_and_reads_as_before() {
    let tmp = tempfile::tempdir().unwrap();
    let setup = setup_with_graphs(&[], tmp.path()).await;
    let (data, schema) = (setup.data, setup.schema);
    for write in [GraphWrite::Update, GraphWrite::Other] {
        assert!(data.check_write("g", write).is_ok());
    }
    assert_eq!(data.live_version("g"), None);
    assert_eq!(data.work_dir().overwrite_keeps("g").unwrap(), None);
    assert_eq!(data.work_dir().hold("g", 0), None);

    let created = r#"mutation { newGraph(path: "g", graphType: EVENT) }"#;
    let created = run_query(&schema, created).await;
    assert!(created.errors.is_empty(), "{:?}", created.errors);
    let added = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "a") { success } } }"#;
    let added = run_query(&schema, added).await;
    assert!(added.errors.is_empty(), "{:?}", added.errors);
    let counted = run_query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
    assert!(counted.errors.is_empty(), "{:?}", counted.errors);
    let counted = counted.data.into_json().unwrap();
    assert_eq!(counted["graph"]["countNodes"], 1, "{counted}");

    overwrite(&data, "g", 20, false).await;
    let root = tmp.path().join("g");
    assert!(root.replaced().unwrap().is_none());
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(read.graph().count_nodes(), 20);
}
