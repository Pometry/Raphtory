//! A move whose delete is refused after its copy, and a swap asked for while a delete or an
//! overwrite holds the graph's stage claim.

use super::{Data, WriteRefused};
use crate::{
    config::app_config::AppConfigBuilder,
    model::App,
    test_support::{graph_with_nodes, run_query, setup_with_graphs, write_versions},
};
use raphtory::{db::api::view::MaterializedGraph, prelude::GraphViewOps};
use raphtory_api::core::storage::graph_folder::{GraphPaths, ROOT_RAPH_PATH};
use std::{
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::timeout;

/// A move whose delete of the source is refused once the copy is made leaves the graph at one
/// path only, not at both.
// Fails today: the copy is kept when the delete is refused, so the graph is at both paths.
#[tokio::test]
async fn a_move_refused_at_its_delete_leaves_the_graph_at_one_path() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs: [(&str, MaterializedGraph); 2] = [
        ("kept", graph_with_nodes(3).into()),
        ("src", graph_with_nodes(3).into()),
    ];
    let setup = setup_with_graphs(&graphs, tmp.path()).await;
    let (data, schema) = (setup.data, setup.schema);
    // Asked for the source when the move starts, and again by its delete: refused from then on.
    let asked = Arc::new(AtomicU32::new(0));
    let asking = asked.clone();
    data.work_dir().set_write_gate(move |path, _| {
        if path == "src" && asking.fetch_add(1, Ordering::AcqRel) > 0 {
            return Err(WriteRefused::Elsewhere);
        }
        Ok(())
    });
    let is_graph = |path: &str| tmp.path().join(path).join(ROOT_RAPH_PATH).is_file();

    // the control: a move the gate lets through leaves only the new path
    let moved = r#"mutation { moveGraph(path: "kept", newPath: "kept_moved") }"#;
    let moved = run_query(&schema, moved).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    assert!(!is_graph("kept") && is_graph("kept_moved"));

    let moved = r#"mutation { moveGraph(path: "src", newPath: "dst") }"#;
    let moved = run_query(&schema, moved).await;
    assert!(
        asked.load(Ordering::Acquire) >= 2,
        "the delete was not asked"
    );
    assert!(!moved.errors.is_empty(), "the move was not refused");
    assert!(
        is_graph("src") != is_graph("dst"),
        "src: {}, dst: {}",
        is_graph("src"),
        is_graph("dst")
    );
}

/// A swap asked for while a delete or an overwrite holds the graph's stage claim is refused at
/// once, not waited for, and changes nothing; once the claim is let go the same swap is taken.
#[tokio::test]
async fn a_swap_while_a_delete_or_overwrite_holds_the_claim_is_refused_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    let schema = App::create_schema().data(data.clone()).finish().unwrap();
    let swap = r#"mutation { setActiveVersion(graphPath: "g", version: 2) }"#;

    // what a delete or an overwrite holds while it replaces the graph
    let replacing = data.write_work_dir_replacing("g").await.unwrap();
    let swapped = timeout(Duration::from_secs(10), run_query(&schema, swap)).await;
    let swapped = swapped.expect("the swap waited for the claim");
    assert_eq!(swapped.errors.len(), 1, "{:?}", swapped.errors);
    let refused = &swapped.errors[0].message;
    assert!(refused.contains("stage already in progress"), "{refused}");
    assert_eq!(root.active_version().unwrap(), 1);
    drop(replacing);

    let swapped = run_query(&schema, swap).await;
    assert!(swapped.errors.is_empty(), "{:?}", swapped.errors);
    assert_eq!(root.active_version().unwrap(), 2);
    let served = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(served.graph().count_nodes(), 12);
}
