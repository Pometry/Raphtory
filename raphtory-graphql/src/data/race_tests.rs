//! Races between two writes of one graph, or a write and a read, each held open with a
//! test-only pause so it happens every time.

use super::{
    data_tests::{kept_on_overwrite, overwrite},
    pause::{Gap, Pause},
};
use crate::{
    test_support::{run_query, setup_with_graphs},
    GQLError,
};
use raphtory::{
    db::api::storage::storage::{Extension, PersistenceStrategy},
    errors::GraphError,
    prelude::{GraphViewOps, StageOps},
};
use raphtory_api::core::storage::graph_folder::GraphPaths;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

/// A stage that starts while a delete or overwrite takes the graph out of the cache does not wait
/// on it forever: the delete holds the graph's claim while the graph leaves the cache.
#[tokio::test]
async fn a_stage_started_as_a_delete_lets_go_of_the_claim_still_ends() {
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

    let staging = Pause::at(Gap::ReplacePreparing);
    // What a stage does: claim, pin the source, stage it, then replace the graph with the stage.
    let staged = {
        let data = data.clone();
        async move {
            let claim = data
                .claim_graph("g")
                .ok_or(GQLError::GraphClaimed { graph: "g".into() })?;
            let source = data.get_graph_unchecked("g").await?;
            let stage = source.graph().stage().map_err(GraphError::from)?;
            let version = stage.graph().version()?;
            let prepare = async move {
                let graph = stage.finish(false).map_err(GraphError::from)?;
                drop(source);
                Ok(Some(graph))
            };
            data.replace_graph_unchecked("g", prepare, move |folder| {
                Ok(folder.set_active_version(version)?)
            })
            .await?;
            drop(claim);
            Ok::<_, GQLError>(())
        }
    };
    let mut stage = tokio::spawn(staging.clone().run(staged));
    // The stage reaches its finish, is answered (refused, say), or waits for the delete: any of
    // these is fine. Only a stage and a delete that never end fail the test.
    let reached = async {
        tokio::select! {
            _ = staging.reached() => false,
            answer = &mut stage => {
                let _refused = answer.unwrap();
                true
            }
        }
    };
    let answered = matches!(timeout(Duration::from_secs(5), reached).await, Ok(true));

    deleting.go();
    // Where it can, the delete takes the graph out of the cache before the stage finishes: the
    // order that has them wait on each other today.
    let started = Instant::now();
    while data.inner.cache.get("g").is_some() && started.elapsed() < Duration::from_secs(3) {
        sleep(Duration::from_millis(10)).await;
    }
    staging.go();
    if !answered {
        let _refused = timeout(Duration::from_secs(10), stage)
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

/// A read during an undo does not keep the undone version cached as the active one.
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

/// Queue the namespace operation behind the only blocking worker and cancel the
/// caller. The worker must retain the directory and descendant claims.
#[test]
fn cancelled_namespace_operations_keep_their_locks_until_io_finishes() {
    use crate::{
        config::app_config::AppConfig, model::graph::namespace::Namespace,
        test_support::write_versions,
    };
    use futures_util::FutureExt;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let data = super::Data::new(tmp.path(), &AppConfig::default(), Default::default());
        for create in [true, false] {
            let (resume, paused) = tokio::sync::oneshot::channel();
            let blocked = tokio::task::spawn_blocking(move || paused.blocking_recv());
            if create {
                assert!(data.create_namespace("ns").now_or_never().is_none());
            } else {
                write_versions(&tmp.path().join("ns/g"), 2, 1);
                let guard = data.work_dir().write().await;
                let ns = Namespace::try_new(guard.into(), "ns".into()).unwrap();
                let children = ns.get_all_children().collect::<Vec<_>>();
                assert!(data
                    .delete_namespace(ns, &children)
                    .now_or_never()
                    .is_none());
                assert!(data.claim_graph("ns/g").is_none());
            }
            assert!(data.work_dir().try_read().is_none());
            resume.send(()).unwrap();
            blocked.await.unwrap().unwrap();
            let _guard = timeout(Duration::from_secs(5), data.work_dir().read())
                .await
                .unwrap();
            assert_eq!(tmp.path().join("ns").exists(), create);
            assert!(data.claim_graph("ns/g").is_some());
        }
    });
}
