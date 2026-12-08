//! Races between two writes of one graph, or a write and a read, each held open with a
//! test-only pause so it happens every time.

use super::{
    data_tests::{kept_on_overwrite, overwrite},
    pause::{Gap, Pause},
};
use crate::test_support::{run_query, setup_with_graphs};
use raphtory::{
    db::api::storage::storage::{Extension, PersistenceStrategy},
    prelude::GraphViewOps,
};
use raphtory_api::core::storage::graph_folder::GraphPaths;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

/// Fails today: a delete lets go of the stage lock before it takes the graph out of the cache.
/// A stage starting in that gap takes the cached graph. The delete's flush then waits for the
/// stage to let go of it, while the stage's finish waits for the delete to let go of the cache
/// entry, and neither ever does. An overwrite waits the same way.
#[tokio::test]
async fn a_stage_started_as_a_delete_lets_go_of_the_stage_lock_still_ends() {
    if !Extension::disk_storage_enabled() {
        eprintln!("skipped: a stage needs a graph on disk, and this build keeps graphs in memory");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let setup = setup_with_graphs(&[], tmp.path()).await;
    let (data, schema) = (setup.data, setup.schema);
    // Made on disk, as a stage needs.
    let created = run_query(
        &schema,
        r#"mutation { newGraph(path: "g", graphType: EVENT) }"#,
    );
    assert!(created.await.errors.is_empty());
    assert!(data.get_cached_graph("g").await.is_some());

    let deleting = Pause::at(Gap::ReplacingUnclaimed);
    let delete = tokio::spawn({
        let data = data.clone();
        deleting
            .clone()
            .run(async move { data.delete_graph("g").await })
    });
    deleting.reached().await;

    let staging = Pause::at(Gap::StageFinishing);
    let query = r#"mutation { stage(graphPath: "g", setActive: true) { version finish } }"#;
    let mut stage = tokio::spawn(
        staging
            .clone()
            .run(async move { run_query(&schema, query).await }),
    );
    // A stage refused outright, as it would be if the delete kept the stage lock, never gets
    // to finish.
    let refused = tokio::select! {
        _ = staging.reached() => None,
        answer = &mut stage => Some(answer.unwrap()),
    };
    if let Some(answer) = &refused {
        let error = answer.errors[0].message.clone();
        assert!(error.contains("stage already in progress"), "{error}");
    }

    deleting.go();
    if refused.is_none() {
        // The stage holds the claim and the cached graph. Once the delete has taken the graph
        // out of the cache, let the stage finish.
        let started = Instant::now();
        while data.inner.cache.get("g").is_some() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the delete never went on"
            );
            sleep(Duration::from_millis(10)).await;
        }
        staging.go();
        timeout(Duration::from_secs(10), stage)
            .await
            .expect("the stage and the delete wait on each other")
            .unwrap();
    }
    let deleted = timeout(Duration::from_secs(10), delete)
        .await
        .expect("the delete and the stage wait on each other");
    deleted.unwrap().unwrap();
    assert!(!tmp.path().join("g").exists());
}

/// Fails today: an undo takes the active graph out of the cache before it moves the pointer
/// back. A read in that gap loads the version the pointer still names, and that version stays
/// cached as the active one after the pointer has moved.
#[tokio::test]
async fn a_read_during_an_undo_does_not_keep_the_undone_version_active() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, _hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;
    assert_eq!(root.active_version().unwrap(), 3);
    drop(data.get_graph_unchecked("g").await.unwrap());

    let undoing = Pause::at(Gap::UndoEvicted);
    let undo = tokio::spawn({
        let data = data.clone();
        undoing
            .clone()
            .run(async move { data.resolve_replaced("g", 1, Some(1), |_| vec![3]).await })
    });
    undoing.reached().await;

    let mut read = tokio::spawn({
        let data = data.clone();
        async move { drop(data.get_graph_unchecked("g").await.unwrap()) }
    });
    // A read the undo holds back would wait for it: let the undo go on after a while.
    let read_first = timeout(Duration::from_secs(2), &mut read).await;
    undoing.go();
    assert!(undo.await.unwrap().unwrap());
    match read_first {
        Ok(read) => read.unwrap(),
        Err(_) => read.await.unwrap(),
    }

    assert_eq!(root.active_version().unwrap(), 1);
    let active = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(
        active.folder().version(),
        1,
        "the undone version is still served"
    );
    assert_eq!(active.graph().count_nodes(), 11);
}
