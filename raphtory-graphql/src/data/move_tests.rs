//! Moves of a graph: races with other moves and deletes, refusals, and what a move keeps.

use super::{data_tests::kept_on_overwrite, Data, DeletionError, InsertionError};
use crate::{
    auth_policy::{AuthPolicyError, AuthorizationPolicy, GraphPermission, NamespacePermission},
    config::app_config::AppConfigBuilder,
    paths::{
        ExistingGraphFolder, InternalPathValidationError, PathValidationError, ValidGraphPaths,
    },
    test_support::{
        assert_is_namespace_dir, hash_files, run_query_as_user, setup_with_graphs,
        setup_with_policy, write_versions, TestSetup,
    },
    GQLError,
};
use async_graphql::Context;
use raphtory::{db::api::view::MaterializedGraph, prelude::*};
use raphtory_api::core::storage::graph_folder::{GraphFolderError, GraphPaths, ROOT_RAPH_PATH};
use std::{fs, future::Future, path::Path, sync::Arc, time::Duration};
use tokio::{task::yield_now, time::timeout};

fn graph(nodes: u64) -> MaterializedGraph {
    let graph = Graph::new();
    for node in 0..nodes {
        graph.add_node(0, node, NO_PROPS, None, None).unwrap();
    }
    graph.into()
}

async fn moving(
    data: Data,
    path: &'static str,
    new_path: &'static str,
    overwrite: bool,
) -> Result<(), GQLError> {
    data.move_graph(path, new_path, overwrite, || Ok(())).await
}

/// Adds a node the server holds only in memory.
async fn add_unsaved_node(data: &Data, path: &str) {
    let graph = data.get_graph_unchecked(path).await.unwrap();
    graph.add_node(1, 99u64, NO_PROPS, None, None).unwrap();
    graph.set_dirty(true);
}

/// The paths among `paths` that hold a graph.
fn graphs_at<'a>(root: &Path, paths: &[&'a str]) -> Vec<&'a str> {
    let at = paths.iter().copied();
    at.filter(|path| root.join(path).join(ROOT_RAPH_PATH).is_file())
        .collect()
}

async fn count_nodes(data: &Data, path: &str) -> usize {
    data.get_graph_unchecked(path)
        .await
        .unwrap()
        .graph()
        .count_nodes()
}

/// With the directory locked, a move keeps its source claim until it can rename.
async fn wait_for_claim(data: &Data, source: &str) {
    timeout(Duration::from_secs(60), async {
        while data.claim_graph(source).is_some() {
            yield_now().await;
        }
    })
    .await
    .expect("move did not claim its source");
}

async fn wait_for_eviction(data: &Data, path: &str) {
    timeout(Duration::from_secs(60), async {
        while data.inner.cache.contains_key(path) {
            yield_now().await;
        }
    })
    .await
    .expect("move did not remove the graph from the cache");
}

/// Start the competing operation while the first move holds both graph claims.
async fn queue_both<A, B>(data: &Data, source: &str, first: A, second: B) -> (A::Output, B::Output)
where
    A: Future + Send + 'static,
    A::Output: Send + 'static,
    B: Future,
{
    let held = data.work_dir().write().await;
    let first = tokio::spawn(first);
    wait_for_claim(data, source).await;
    tokio::pin!(second);
    assert!(futures_util::poll!(&mut second).is_pending());
    drop(held);
    let (first, second) = timeout(Duration::from_secs(60), async {
        tokio::join!(first, second)
    })
    .await
    .expect("the two requests never finished");
    (first.unwrap(), second)
}

#[tokio::test]
async fn retained_moves_keep_the_source_and_report_only_successful_grants() {
    for (to, overwrite) in [("new", false), ("g", true)] {
        let tmp = tempfile::tempdir().unwrap();
        let (data, _hold) = kept_on_overwrite(tmp.path());
        let src = tmp.path().join("from");
        let dst = tmp.path().join(to);
        write_versions(&src, 2, 1);
        fs::write(src.join("data0/shared"), "stage data").unwrap();
        fs::hard_link(src.join("data0/shared"), src.join("data1/shared")).unwrap();
        let original = hash_files(&src);
        let moves = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observed = moves.clone();
        data.work_dir()
            .set_move_retention(
                |from, path, version| {
                    assert_eq!(from, "from");
                    assert!(matches!((path, version), ("new", Some(1)) | ("g", None)));
                    Ok([0, 1, 2].into())
                },
                move |from, to| observed.lock().push((from.to_owned(), to.to_owned())),
            )
            .unwrap();
        let refused = data.move_graph("from", to, overwrite, || {
            Err(GQLError::InvalidFilter("refused".into()))
        });
        assert!(refused.await.is_err());
        assert!(moves.lock().is_empty());
        assert_eq!(hash_files(&src), original);
        if overwrite {
            assert_eq!(dst.active_version().unwrap(), 1);
            assert_eq!(dst.all_versions().unwrap(), [0, 1, 2]);
        } else {
            assert!(!dst.exists());
        }

        moving(data.clone(), "from", to, overwrite).await.unwrap();
        // The background scratch cleanup owns the directory until it finishes.
        drop(data.work_dir().read().await);
        assert_eq!(*moves.lock(), [("from".to_owned(), to.to_owned())]);
        assert_eq!(hash_files(&src), original);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let inode = |path| fs::metadata(path).unwrap().ino();
            let (active, older) = if overwrite { (3, 4) } else { (1, 0) };
            let shared = |version| inode(dst.join(format!("data{version}/shared")));
            assert_eq!(shared(active), shared(older));
            assert_ne!(shared(active), inode(src.join("data0/shared")));
        }
        if overwrite {
            assert_eq!(dst.replaced().unwrap().unwrap().kept, 1);
            assert_eq!(dst.active_version().unwrap(), 3);
            assert_eq!(dst.all_versions().unwrap(), [0, 1, 2, 3, 4, 5]);
        } else {
            let copied = hash_files(&dst);
            assert_eq!(copied.len(), original.len());
            for (path, hash) in &original {
                assert_eq!(&copied[&dst.join(path.strip_prefix(&src).unwrap())], hash);
            }
        }
    }
}

/// One inactive version has already been added when the next reservation fails.
#[tokio::test]
async fn a_failed_history_reservation_restores_both_graphs() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let tmp = tempfile::tempdir().unwrap();
    let (data, _hold) = kept_on_overwrite(tmp.path());
    let src = tmp.path().join("from");
    let dst = tmp.path().join("g");
    write_versions(&src, 2, 1);
    let original = (hash_files(&src), hash_files(&dst));
    data.work_dir()
        .set_move_retention(
            |_, _, _| Ok([0, 1, 2].into()),
            |_, _| panic!("a failed move must not be published"),
        )
        .unwrap();
    let next = AtomicU32::new(3);
    data.work_dir()
        .set_version_picker(move |_| match next.fetch_add(1, Ordering::Relaxed) {
            5 => Err(std::io::Error::other("reservation failed")),
            version => Ok(version),
        })
        .unwrap();
    let refused = data
        .move_graph("from", "g", true, || panic!("no grant"))
        .await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("reservation failed"), "{error}");
    drop(data.work_dir().read().await);
    assert_eq!((hash_files(&src), hash_files(&dst)), original);
}

/// Two moves of one graph at once leave it at one path.
#[tokio::test]
async fn two_moves_of_one_graph_at_once_leave_it_at_one_path() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("src", graph(3))], tmp.path()).await;
    let (first, second) = queue_both(
        &data,
        "src",
        moving(data.clone(), "src", "a", false),
        moving(data.clone(), "src", "b", false),
    )
    .await;

    first.unwrap();
    assert!(
        matches!(
            second,
            Err(GQLError::Validation(
                PathValidationError::GraphNotExistsError(_)
            ))
        ),
        "{second:?}"
    );
    assert_eq!(graphs_at(tmp.path(), &["src", "a", "b"]), ["a"]);
    assert_eq!(count_nodes(&data, "a").await, 3);
}

/// A delete queued behind a move of the same graph finds no graph.
#[tokio::test]
async fn a_delete_queued_behind_a_move_finds_no_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("src", graph(3))], tmp.path()).await;
    let (moved, deleted) = queue_both(&data, "src", moving(data.clone(), "src", "dst", false), {
        let data = data.clone();
        async move { data.delete_graph("src").await }
    })
    .await;

    moved.unwrap();
    assert!(
        matches!(
            deleted,
            Err(DeletionError::PathValidation(
                PathValidationError::GraphNotExistsError(_)
            ))
        ),
        "{deleted:?}"
    );
    assert_eq!(graphs_at(tmp.path(), &["src", "dst"]), ["dst"]);
}

/// Opposite overwriting moves at once both run; the second moves the graph back.
#[tokio::test]
async fn opposite_overwriting_moves_at_once_do_not_deadlock() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("a", graph(2)), ("b", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    let (there, back) = queue_both(
        &data,
        "a",
        moving(data.clone(), "a", "b", true),
        moving(data.clone(), "b", "a", true),
    )
    .await;

    there.unwrap();
    back.unwrap();
    assert_eq!(graphs_at(tmp.path(), &["a", "b"]), ["a"]);
    assert_eq!(count_nodes(&data, "a").await, 2);
}

/// A refused move keeps every graph, and the unsaved writes of the graph it would replace.
#[tokio::test]
async fn a_refused_move_keeps_every_graph_and_unsaved_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5)), ("ns/inner", graph(1))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    add_unsaved_node(&data, "h").await;

    let no_source = data.move_graph("nope", "h", true, || Ok(())).await;
    assert!(
        matches!(
            no_source,
            Err(GQLError::Validation(
                PathValidationError::GraphNotExistsError(_)
            ))
        ),
        "{no_source:?}"
    );
    let onto_namespace = data.move_graph("g", "ns", true, || Ok(())).await;
    assert!(
        matches!(
            onto_namespace,
            Err(GQLError::Validation(
                PathValidationError::NamespaceExistsError(_)
            ))
        ),
        "{onto_namespace:?}"
    );
    let paths = ["g", "h", "ns/inner"];
    assert_eq!(graphs_at(tmp.path(), &paths), paths);
    assert_eq!(count_nodes(&data, "h").await, 6);
}

/// A move makes its namespaces, replaces with `overwrite`, and keeps unsaved writes.
#[tokio::test]
async fn a_move_makes_namespaces_replaces_and_keeps_unsaved_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    add_unsaved_node(&data, "g").await;

    data.move_graph("g", "a/b/g", false, || Ok(()))
        .await
        .unwrap();
    assert_is_namespace_dir(&tmp.path().join("a"));
    assert_is_namespace_dir(&tmp.path().join("a/b"));
    // read from disk: the move leaves the new path out of the cache
    assert!(data.get_cached_graph("a/b/g").await.is_none());
    assert_eq!(count_nodes(&data, "a/b/g").await, 4);

    data.move_graph("a/b/g", "h", true, || Ok(()))
        .await
        .unwrap();
    assert_eq!(graphs_at(tmp.path(), &["g", "a/b/g", "h"]), ["h"]);
    assert_eq!(count_nodes(&data, "h").await, 4);
    assert!(!tmp.path().join(".replaced").exists());
}

/// An overwriting move whose grant fails leaves both graphs as they were, unsaved writes too.
#[tokio::test]
async fn a_refused_overwriting_move_puts_back_the_graph_it_replaced() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    add_unsaved_node(&data, "h").await;
    let refused = || Err(GQLError::InvalidFilter("refused".into()));
    let moved = data.move_graph("g", "h", true, refused).await;
    assert!(
        matches!(moved, Err(GQLError::InvalidFilter(_))),
        "{moved:?}"
    );
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["g", "h"]);
    assert_eq!(count_nodes(&data, "g").await, 3);
    assert_eq!(count_nodes(&data, "h").await, 6);
    assert!(!tmp.path().join(".replaced").exists());
    assert!(!tmp.path().join(".dirty_directory").exists());
}

#[tokio::test]
async fn retained_overwrite_move_requires_the_full_source_inventory() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("h"), 2, 1);
    let (data, _hold) = kept_on_overwrite(tmp.path());
    let before = hash_files(tmp.path());

    let result = data
        .move_graph("h", "g", true, || panic!("unexpected grant"))
        .await;
    assert!(matches!(result, Err(GQLError::WriteUnsupported { .. })));
    assert_eq!(hash_files(tmp.path()), before);
}

/// The destination hook can refuse a move after the active source data has been staged.
#[tokio::test]
async fn failed_move_overwrite_keeps_both_graphs_after_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    write_versions(&src, 3, 2);
    write_versions(&dst, 2, 1);
    let before = hash_files(tmp.path());
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    data.work_dir()
        .set_move_retention(
            |_, _, _| Ok([0, 1, 2, 3].into()),
            |_, _| panic!("failed move published"),
        )
        .unwrap();
    let staged = dst.join("data3");
    data.work_dir()
        .set_overwrite_keep(move |path| {
            assert_eq!(path, "dst");
            if staged.is_dir() {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            Ok(Some(1))
        })
        .unwrap();

    let moved = data.move_graph("src", "dst", true, || Ok(())).await;
    let Err(GQLError::Validation(PathValidationError::InternalError {
        graph,
        error: InternalPathValidationError::GraphFolderError(GraphFolderError::Io(error)),
    })) = moved
    else {
        panic!("expected overwrite refusal, got {moved:?}");
    };
    assert_eq!(graph, "dst");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    drop(data);

    let reopened = Data::new(tmp.path(), &config, Default::default());
    assert_eq!(count_nodes(&reopened, "src").await, 12);
    assert_eq!(count_nodes(&reopened, "dst").await, 11);
    assert_eq!(hash_files(tmp.path()), before);
}

#[tokio::test]
async fn failed_move_overwrite_grant_restores_the_original_pointer() {
    let tmp = tempfile::tempdir().unwrap();
    let dst = tmp.path().join("g");
    write_versions(&tmp.path().join("src"), 0, 0);
    let (data, _hold) = kept_on_overwrite(tmp.path());
    data.work_dir()
        .set_move_retention(
            |_, _, _| Ok([0].into()),
            |_, _| panic!("failed move published"),
        )
        .unwrap();
    let before = hash_files(tmp.path());
    let refused = || {
        assert_eq!(dst.active_version().unwrap(), 3);
        assert!(dst.replaced().unwrap().is_some());
        Err(GQLError::InvalidFilter("refused".into()))
    };

    let moved = data.move_graph("src", "g", true, refused).await;
    assert!(matches!(moved, Err(GQLError::InvalidFilter(_))));
    drop(data.work_dir().read().await);
    assert_eq!(hash_files(tmp.path()), before);
}

/// An overwriting move to another case of its own name keeps the graph.
#[tokio::test]
async fn a_move_to_another_case_of_its_name_keeps_the_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    data.move_graph("g", "G", true, || Ok(())).await.unwrap();
    let names = fs::read_dir(tmp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name());
    let names: Vec<_> = names.filter(|name| name == "g" || name == "G").collect();
    assert_eq!(names, ["G"]);
    assert_eq!(count_nodes(&data, "G").await, 3);
}

/// What a crash left set aside is cleaned up before the next overwriting move sets one aside.
#[tokio::test]
async fn a_graph_left_set_aside_by_a_crash_is_cleaned_up() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    fs::create_dir(tmp.path().join(".replaced")).unwrap();
    fs::write(tmp.path().join(".replaced/left"), "").unwrap();
    fs::write(
        tmp.path().join(".dirty_directory"),
        r#"{"path":".replaced"}"#,
    )
    .unwrap();
    data.move_graph("g", "h", true, || Ok(())).await.unwrap();
    assert_eq!(count_nodes(&data, "h").await, 3);
    assert!(!tmp.path().join(".replaced").exists());
    assert!(!tmp.path().join(".dirty_directory").exists());
}

/// Grants write everywhere, and fails to grant on a new graph.
struct NoGrants;

impl AuthorizationPolicy for NoGrants {
    fn graph_permissions(
        &self,
        _ctx: &Context<'_>,
        _path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError> {
        Ok(Some(GraphPermission::Write))
    }

    fn namespace_permissions(
        &self,
        _ctx: &Context<'_>,
        _path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
        Ok(Some(NamespacePermission::Write))
    }

    fn on_graph_created(&self, _ctx: &Context<'_>, path: &str) -> Result<(), AuthPolicyError> {
        Err(AuthPolicyError::new(format!("no grant on {path}")))
    }
}

#[tokio::test]
async fn failed_reopen_restores_the_destination_before_grant() {
    for target in ["fresh", "dst"] {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("dst");
        write_versions(&dst, 2, 1);
        let before = hash_files(tmp.path());
        let TestSetup { data, .. } = setup_with_policy(&[], tmp.path(), Arc::new(NoGrants)).await;
        data.work_dir().set_overwrite_keep(|_| Ok(Some(1))).unwrap();
        let guard = data.write_work_dir_replacing(target).await.unwrap();
        let folder = guard.validate_path_for_insert(target, true).unwrap();
        // A metadata file passes the folder check. Only the subsequent reopen decodes it.
        let result = data
            .insert_granted::<GQLError>(
                folder,
                super::GraphInput::files(false, |folder| {
                    fs::write(folder.graph_folder().graph_meta_path().unwrap(), b"{").unwrap();
                    Ok(())
                }),
                || panic!("an unreadable graph must never be granted"),
            )
            .await;
        assert!(matches!(
            result,
            Err(GQLError::Insertion(InsertionError::GraphError { .. }))
        ));
        assert!(!tmp.path().join("fresh").exists());
        assert_eq!(hash_files(tmp.path()), before);
        drop(data);
        let reopened = Data::new(
            tmp.path(),
            &AppConfigBuilder::new().build(),
            Default::default(),
        );
        assert_eq!(count_nodes(&reopened, "dst").await, 11);
    }
}

#[tokio::test]
async fn cancelled_creation_rolls_back_after_the_installer_finishes() {
    let tmp = tempfile::tempdir().unwrap();
    let dst = tmp.path().join("dst");
    write_versions(&dst, 2, 1);
    let before = hash_files(tmp.path());
    let TestSetup { data, .. } = setup_with_policy(&[], tmp.path(), Arc::new(NoGrants)).await;
    let guard = data.write_work_dir_replacing("dst").await.unwrap();
    let folder = guard.validate_path_for_insert("dst", true).unwrap();
    let (started, installing) = tokio::sync::oneshot::channel();
    let (resume, wait) = std::sync::mpsc::channel();
    let install = data.insert_granted::<GQLError>(
        folder,
        super::GraphInput::files(false, move |folder| {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            folder.write_graph_data(graph(5), Default::default())?;
            Ok(())
        }),
        || panic!("cancelled request reached the grant"),
    );
    let mut install = Box::pin(install);
    tokio::select! {
        result = &mut install => panic!("request finished too early: {result:?}"),
        ready = installing => ready.unwrap(),
    }
    drop(install);
    assert!(data.claim_graph("dst").is_none());
    resume.send(()).unwrap();
    drop(
        timeout(Duration::from_secs(10), data.work_dir().read())
            .await
            .unwrap(),
    );
    assert_eq!(hash_files(tmp.path()), before);
    assert_eq!(count_nodes(&data, "dst").await, 11);
}

#[tokio::test]
async fn pending_overwrite_is_refused_before_allocating_another_version() {
    let tmp = tempfile::tempdir().unwrap();
    let (data, _hold) = kept_on_overwrite(tmp.path());
    super::data_tests::overwrite(&data, "g", 20, false).await;
    let before = hash_files(tmp.path());
    data.work_dir()
        .set_version_picker(|_| panic!("second overwrite allocated a version"))
        .unwrap();
    let guard = data.write_work_dir_replacing("g").await.unwrap();
    assert!(guard.validate_path_for_insert("g", true).is_err());
    assert_eq!(hash_files(tmp.path()), before);
}

#[tokio::test]
async fn failed_creation_grant_keeps_the_previous_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let dst = tmp.path().join("dst");
    write_versions(&dst, 2, 1);
    let TestSetup { data, schema } =
        setup_with_policy(&[("src", graph(3))], tmp.path(), Arc::new(NoGrants)).await;
    data.work_dir().set_overwrite_keep(|_| Ok(Some(1))).unwrap();

    for target in ["fresh", "dst"] {
        let query = format!(
            r#"mutation {{ copyGraph(path: "src", newPath: "{target}", overwrite: true) }}"#
        );
        let response = run_query_as_user(&schema, &query).await;
        assert_eq!(response.errors.len(), 1, "{response:?}");
        assert!(response.errors[0]
            .message
            .contains("access policy is misconfigured"));
        assert!(!tmp.path().join("fresh").exists());
        assert_eq!(dst.active_version().unwrap(), 1);
        assert_eq!(dst.all_versions().unwrap(), [0, 1, 2]);
        assert!(dst.replaced().unwrap().is_none());
    }
    drop((schema, data));
    let reopened = Data::new(
        tmp.path(),
        &AppConfigBuilder::new().build(),
        Default::default(),
    );
    assert_eq!(count_nodes(&reopened, "dst").await, 11);
}

/// Without a retention hook the old graph must also survive. A second replacement
/// waits for rollback and can then write to the same path.
#[tokio::test]
async fn failed_creation_grant_blocks_a_second_replacement_until_rollback() {
    let tmp = tempfile::tempdir().unwrap();
    let dst = tmp.path().join("dst");
    write_versions(&dst, 2, 1);
    let TestSetup { data, .. } = setup_with_policy(&[], tmp.path(), Arc::new(NoGrants)).await;
    let guard = data.write_work_dir_replacing("dst").await.unwrap();
    let folder = guard.validate_path_for_insert("dst", true).unwrap();
    let mut next = Box::pin(data.write_work_dir_replacing("dst"));
    let refused = data
        .insert_granted(folder, super::GraphInput::Graph(graph(3)), || {
            assert_eq!(dst.active_version().unwrap(), 3);
            assert!(data.claim_graph("dst").is_none());
            assert!(futures_util::FutureExt::now_or_never(next.as_mut()).is_none());
            Err(GQLError::InvalidFilter("refused".into()))
        })
        .await;
    assert!(matches!(refused, Err(GQLError::InvalidFilter(_))));
    let guard = timeout(Duration::from_secs(5), next)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dst.active_version().unwrap(), 1);
    assert_eq!(dst.all_versions().unwrap(), [0, 1, 2]);
    let folder = guard.validate_path_for_insert("dst", true).unwrap();
    data.insert_graph(folder, graph(5)).await.unwrap();
    assert_eq!(count_nodes(&data, "dst").await, 5);
    assert_eq!(dst.all_versions().unwrap(), [3]);
}

/// A move whose grant on the new path fails is moved back, and answered as a policy fault.
#[tokio::test]
async fn a_move_whose_grant_fails_is_moved_back() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } =
        setup_with_policy(&[("g", graph(3))], tmp.path(), Arc::new(NoGrants)).await;
    let query = r#"mutation { moveGraph(path: "g", newPath: "ns/h", overwrite: false) }"#;
    let moved = run_query_as_user(&schema, query).await;
    assert_eq!(moved.errors.len(), 1, "{:?}", moved.errors);
    let refused = &moved.errors[0].message;
    assert!(
        refused.contains("access policy is misconfigured"),
        "{refused}"
    );
    assert_eq!(graphs_at(tmp.path(), &["g", "ns/h"]), ["g"]);
    assert_eq!(count_nodes(&data, "g").await, 3);
}

/// A read-only graph in the cache moves: there is nothing in memory to save.
#[tokio::test]
async fn a_cached_read_only_graph_moves() {
    let tmp = tempfile::tempdir().unwrap();
    setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    assert_eq!(count_nodes(&data, "g").await, 3);
    data.move_graph("g", "h", false, || Ok(())).await.unwrap();
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["h"]);
    assert_eq!(count_nodes(&data, "h").await, 3);
}

/// A move refused under a plain file leaves the work dir usable.
#[tokio::test]
async fn a_move_refused_under_a_plain_file_leaves_the_work_dir_usable() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    fs::write(tmp.path().join("notes"), "not a namespace").unwrap();
    let refused = data.move_graph("g", "notes/a/g", false, || Ok(())).await;
    assert!(refused.is_err(), "{refused:?}");
    data.move_graph("g", "h", false, || Ok(())).await.unwrap();
    assert_eq!(count_nodes(&data, "h").await, 3);
}

/// A move dropped while it waits for the graph still saves its unsaved writes.
#[tokio::test]
async fn a_move_dropped_while_waiting_keeps_unsaved_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    add_unsaved_node(&data, "g").await;
    let held = data.get_graph_unchecked("g").await.unwrap();

    let dropped = tokio::spawn(moving(data.clone(), "g", "m", false));
    wait_for_eviction(&data, "g").await;
    dropped.abort();
    assert!(dropped.await.unwrap_err().is_cancelled());
    drop(held);

    assert_eq!(count_nodes(&data, "g").await, 4);
    assert!(graphs_at(tmp.path(), &["m"]).is_empty());
}

/// A move waits for a query still reading the graph, as a delete does.
#[tokio::test]
async fn a_move_waits_for_a_reader_of_the_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    let read_g = data.get_graph_unchecked("g").await.unwrap().graph().clone();
    let read_h = data.get_graph_unchecked("h").await.unwrap().graph().clone();

    let moved = tokio::spawn(moving(data.clone(), "g", "h", true));
    wait_for_eviction(&data, "h").await;
    assert!(!moved.is_finished());
    drop(read_h);
    wait_for_eviction(&data, "g").await;
    assert!(!moved.is_finished());
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["g", "h"]);
    assert_eq!(read_g.count_nodes(), 3);
    drop(read_g);

    timeout(Duration::from_secs(60), moved)
        .await
        .expect("the move never finished")
        .unwrap()
        .unwrap();
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["h"]);
    assert_eq!(count_nodes(&data, "h").await, 3);
}

/// A request that reloads the graph just before the move locks can still take the lock itself.
#[tokio::test]
async fn a_move_does_not_wait_under_the_lock_for_a_graph_loaded_again() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, .. } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    let reading = data.work_dir().read().await;
    let moved = tokio::spawn(moving(data.clone(), "g", "h", false));
    wait_for_claim(&data, "g").await;
    let folder = ExistingGraphFolder::try_from(reading.clone().into(), "g").unwrap();
    let loaded = data
        .inner
        .cache
        .get_or_insert("g", data.read_graph_from_disk(folder));
    let loaded = loaded.await.unwrap();
    drop(reading);

    let locked = timeout(Duration::from_secs(60), data.work_dir().read())
        .await
        .expect("the move held the lock while it waited for the graph");
    drop(locked);
    drop(loaded);
    timeout(Duration::from_secs(60), moved)
        .await
        .expect("the move never finished")
        .unwrap()
        .unwrap();
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["h"]);
}

/// A move into its own folder, or under another graph, is refused and keeps the graph.
#[tokio::test]
async fn a_move_under_a_graph_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    for under in ["g/inner", "h/inner"] {
        let refused = data.move_graph("g", under, true, || Ok(())).await;
        assert!(
            matches!(
                refused,
                Err(GQLError::Validation(
                    PathValidationError::InvalidPath { .. }
                ))
            ),
            "{refused:?}"
        );
    }
    assert_eq!(graphs_at(tmp.path(), &["g", "h"]), ["g", "h"]);
    assert_eq!(count_nodes(&data, "g").await, 3);
}

/// A refused move that cannot be moved back keeps the graph it replaced on disk.
#[tokio::test]
async fn a_refused_move_stuck_at_the_new_path_keeps_the_graph_it_replaced() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, .. } = setup_with_graphs(&graphs, tmp.path()).await;
    drop(graphs);
    let refused = || {
        fs::create_dir_all(tmp.path().join("g/in_the_way")).unwrap();
        Err(GQLError::InvalidFilter("refused".into()))
    };
    let moved = data.move_graph("g", "h", true, refused).await;
    assert!(moved.is_err(), "{moved:?}");

    assert_eq!(count_nodes(&data, "h").await, 3);
    let entries = fs::read_dir(tmp.path()).unwrap();
    let kept: Vec<_> = entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with(".replaced-")
        })
        .collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(kept[0].join(ROOT_RAPH_PATH).is_file());
    assert!(!tmp.path().join(".dirty_directory").exists());
}

#[tokio::test]
async fn regression_retained_move_requires_retention_at_installation() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    write_versions(&src, 2, 1);
    write_versions(&dst, 2, 1);
    fs::write(src.join("data0/shared"), "stage data").unwrap();
    fs::hard_link(src.join("data0/shared"), src.join("data1/shared")).unwrap();
    let before = hash_files(tmp.path());
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    data.work_dir()
        .set_move_retention(
            |_, _, _| Ok([0, 1, 2].into()),
            |_, _| panic!("published without retention"),
        )
        .unwrap();
    let staged = dst.join("data3");
    data.work_dir()
        .set_overwrite_keep(move |_| Ok((!staged.is_dir()).then_some(1)))
        .unwrap();

    let moved = data
        .move_graph("src", "dst", true, || panic!("unexpected grant"))
        .await;
    assert!(moved.is_err());
    drop(data);
    let reopened = Data::new(tmp.path(), &config, Default::default());
    assert_eq!(count_nodes(&reopened, "dst").await, 11);
    assert_eq!(hash_files(tmp.path()), before);
}
