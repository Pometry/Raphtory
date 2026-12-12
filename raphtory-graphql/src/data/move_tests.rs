//! Moves of a graph that race other moves and deletes of it, the moves refused before anything
//! is written, and what a move keeps.

use super::Data;
use crate::{
    auth_policy::{AuthPolicyError, AuthorizationPolicy, GraphPermission, NamespacePermission},
    config::app_config::AppConfigBuilder,
    test_support::{
        assert_is_namespace_dir, run_query, run_query_as_user, setup_with_graphs,
        setup_with_policy, TestSetup,
    },
};
use async_graphql::dynamic::Schema;
use raphtory::{db::api::view::MaterializedGraph, prelude::*};
use raphtory_api::core::storage::graph_folder::ROOT_RAPH_PATH;
use std::{fs, path::Path, sync::Arc, time::Duration};
use tokio::{task::JoinHandle, time::timeout};
use walkdir::WalkDir;

fn graph(nodes: u64) -> MaterializedGraph {
    let graph = Graph::new();
    for node in 0..nodes {
        graph.add_node(0, node, NO_PROPS, None, None).unwrap();
    }
    graph.into()
}

fn move_query(path: &str, new_path: &str, overwrite: bool) -> String {
    format!(
        r#"mutation {{ moveGraph(path: "{path}", newPath: "{new_path}", overwrite: {overwrite}) }}"#
    )
}

fn delete_query(path: &str) -> String {
    format!(r#"mutation {{ deleteGraph(path: "{path}") }}"#)
}

fn spawn_query(schema: &Schema, query: String) -> JoinHandle<async_graphql::Response> {
    let schema = schema.clone();
    tokio::spawn(async move { run_query(&schema, &query).await })
}

/// The paths among `paths` that hold a graph.
fn graphs_at<'a>(root: &Path, paths: &[&'a str]) -> Vec<&'a str> {
    let at = paths.iter().copied();
    at.filter(|path| root.join(path).join(ROOT_RAPH_PATH).is_file())
        .collect()
}

async fn count_nodes(data: &Data, path: &str) -> usize {
    data.get_graph_for_test(path)
        .await
        .unwrap()
        .graph()
        .count_nodes()
}

/// Every file and folder under `root`.
fn listing(root: &Path) -> Vec<String> {
    let entries = WalkDir::new(root).sort_by_file_name().into_iter();
    entries
        .map(|entry| entry.unwrap().path().display().to_string())
        .collect()
}

/// Returns once `writers` requests wait for the work dir lock the test holds: each holds a
/// clone of the lock while it waits, besides the work dir's own and the test's guard.
async fn queued(data: &Data, writers: usize) {
    while Arc::strong_count(&data.work_dir().lock) < 2 + writers {
        tokio::task::yield_now().await;
    }
}

/// Starts `first`, then `second` once `first` waits for the work dir lock, and lets both go once
/// `second` waits too: the lock is taken in that order.
async fn queue_both(
    data: &Data,
    schema: &Schema,
    first: String,
    second: String,
) -> (async_graphql::Response, async_graphql::Response) {
    let held = data.work_dir().write().await;
    let first = spawn_query(schema, first);
    queued(data, 1).await;
    let second = spawn_query(schema, second);
    queued(data, 2).await;
    drop(held);
    let both = async { (first.await.unwrap(), second.await.unwrap()) };
    timeout(Duration::from_secs(60), both)
        .await
        .expect("the two requests waited on each other")
}

/// Two moves of one graph to different paths at once: one is made, the other finds no graph,
/// and the graph is at one path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_moves_of_one_graph_at_once_leave_it_at_one_path() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } = setup_with_graphs(&[("src", graph(3))], tmp.path()).await;
    let (first, second) = queue_both(
        &data,
        &schema,
        move_query("src", "a", false),
        move_query("src", "b", false),
    )
    .await;

    assert!(first.errors.is_empty(), "{:?}", first.errors);
    assert_eq!(second.errors.len(), 1, "{:?}", second.errors);
    let refused = &second.errors[0].message;
    assert!(refused.contains("Graph 'src' does not exist"), "{refused}");
    assert_eq!(graphs_at(tmp.path(), &["src", "a", "b"]), ["a"]);
    assert_eq!(count_nodes(&data, "a").await, 3);
}

/// A delete and a move of one graph at once, in both orders: whichever comes second finds no
/// graph, and a move says so only when the graph is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_racing_a_move_never_gets_a_false_not_found() {
    for delete_first in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let TestSetup { data, schema } = setup_with_graphs(&[("src", graph(3))], tmp.path()).await;
        let (moving, deleting) = (move_query("src", "dst", false), delete_query("src"));
        let (moved, deleted) = if delete_first {
            let (deleted, moved) = queue_both(&data, &schema, deleting, moving).await;
            (moved, deleted)
        } else {
            queue_both(&data, &schema, moving, deleting).await
        };

        let (won, lost) = if delete_first {
            (&deleted, &moved)
        } else {
            (&moved, &deleted)
        };
        assert!(won.errors.is_empty(), "{:?}", won.errors);
        assert_eq!(lost.errors.len(), 1, "{:?}", lost.errors);
        let refused = &lost.errors[0].message;
        assert!(refused.contains("Graph 'src' does not exist"), "{refused}");
        let left: &[&str] = if delete_first { &[] } else { &["dst"] };
        assert_eq!(graphs_at(tmp.path(), &["src", "dst"]), left);
    }
}

/// `a -> b` and `b -> a`, both overwriting, at once: neither waits for the other, and the second
/// moves back what the first moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opposite_overwriting_moves_at_once_do_not_deadlock() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("a", graph(2)), ("b", graph(5))];
    let TestSetup { data, schema } = setup_with_graphs(&graphs, tmp.path()).await;
    let (there, back) = queue_both(
        &data,
        &schema,
        move_query("a", "b", true),
        move_query("b", "a", true),
    )
    .await;

    assert!(there.errors.is_empty(), "{:?}", there.errors);
    assert!(back.errors.is_empty(), "{:?}", back.errors);
    assert_eq!(graphs_at(tmp.path(), &["a", "b"]), ["a"]);
    assert_eq!(count_nodes(&data, "a").await, 2);
}

/// A move under the graph itself, onto a graph without `overwrite`, onto a namespace, or of no
/// graph is refused, and nothing in the work dir changes. A move onto itself is a no-op.
#[tokio::test]
async fn refused_moves_write_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5)), ("ns/inner", graph(1))];
    let TestSetup { data, schema } = setup_with_graphs(&graphs, tmp.path()).await;
    let before = listing(tmp.path());
    let refusals = [
        (move_query("g", "g/x", false), "Invalid path 'g/x'"),
        (move_query("g", "g/x", true), "Invalid path 'g/x'"),
        (move_query("g", "h", false), "Graph 'h' already exists"),
        (move_query("g", "ns", true), "Namespace 'ns' already exists"),
        (
            move_query("nope", "x", false),
            "Graph 'nope' does not exist",
        ),
    ];
    for (query, expected) in refusals {
        let moved = run_query(&schema, &query).await;
        assert_eq!(moved.errors.len(), 1, "{query}: {:?}", moved.errors);
        let refused = &moved.errors[0].message;
        assert!(refused.contains(expected), "{query}: {refused}");
        assert_eq!(listing(tmp.path()), before, "{query}");
    }

    let moved = run_query(&schema, &move_query("g", "g", true)).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    assert_eq!(listing(tmp.path()), before);
    assert_eq!(count_nodes(&data, "g").await, 3);
}

/// A move makes the namespaces above its new path, replaces the graph there with `overwrite`,
/// and takes along writes the server held only in memory.
#[tokio::test]
async fn a_move_makes_namespaces_replaces_and_keeps_unsaved_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let graphs = [("g", graph(3)), ("h", graph(5))];
    let TestSetup { data, schema } = setup_with_graphs(&graphs, tmp.path()).await;
    let write = r#"query { updateGraph(path: "g") { addNode(time: 1, name: 99) { success } } }"#;
    let written = run_query(&schema, write).await;
    assert!(written.errors.is_empty(), "{:?}", written.errors);

    let moved = run_query(&schema, &move_query("g", "a/b/g", false)).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    assert_is_namespace_dir(&tmp.path().join("a"));
    assert_is_namespace_dir(&tmp.path().join("a/b"));
    // read from disk: the move leaves the new path out of the cache
    assert!(data.get_cached_graph("a/b/g").await.is_none());
    assert_eq!(count_nodes(&data, "a/b/g").await, 4);

    let moved = run_query(&schema, &move_query("a/b/g", "h", true)).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    assert_eq!(graphs_at(tmp.path(), &["g", "a/b/g", "h"]), ["h"]);
    assert_eq!(count_nodes(&data, "h").await, 4);
}

/// A move to the same name in other case, with `overwrite`, keeps the graph. On a file system that
/// ignores case both names are one folder, which is what this checks; elsewhere it is a plain move.
#[tokio::test]
async fn a_move_to_another_case_of_its_name_keeps_the_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    let moved = run_query(&schema, &move_query("g", "G", true)).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    let names = fs::read_dir(tmp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name());
    let names: Vec<_> = names.filter(|name| name == "g" || name == "G").collect();
    assert_eq!(names, ["G"]);
    assert_eq!(count_nodes(&data, "G").await, 3);
}

/// Grants write everywhere, and fails to grant on a new graph.
struct NoGrants;

impl AuthorizationPolicy for NoGrants {
    fn graph_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError> {
        Ok(Some(GraphPermission::Write))
    }

    fn namespace_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
        Ok(Some(NamespacePermission::Write))
    }

    fn on_graph_created(
        &self,
        _ctx: &async_graphql::Context<'_>,
        path: &str,
    ) -> Result<(), AuthPolicyError> {
        Err(AuthPolicyError::new(format!("no grant on {path}")))
    }
}

/// A move whose grant on the new path fails is moved back, and answered as a policy fault.
#[tokio::test]
async fn a_move_whose_grant_fails_is_moved_back() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } =
        setup_with_policy(&[("g", graph(3))], tmp.path(), Arc::new(NoGrants)).await;
    let moved = run_query_as_user(&schema, &move_query("g", "ns/h", false)).await;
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

/// A move under a plain file is refused, and leaves no crash marker that would make every later
/// path check fail.
#[tokio::test]
async fn a_move_under_a_plain_file_writes_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    fs::write(tmp.path().join("notes"), "not a namespace").unwrap();
    let before = listing(tmp.path());
    for new_path in ["notes/g", "notes/a/g"] {
        let moved = run_query(&schema, &move_query("g", new_path, false)).await;
        assert_eq!(moved.errors.len(), 1, "{new_path}: {:?}", moved.errors);
        assert_eq!(listing(tmp.path()), before, "{new_path}");
    }
    let moved = run_query(&schema, &move_query("g", "h", false)).await;
    assert!(moved.errors.is_empty(), "{:?}", moved.errors);
    assert_eq!(count_nodes(&data, "h").await, 3);
}

/// An overwriting move that is refused keeps the writes the server held only in memory for the
/// graph it would have replaced.
#[tokio::test]
async fn a_refused_overwrite_keeps_the_unsaved_writes_of_its_target() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } = setup_with_graphs(&[("h", graph(5))], tmp.path()).await;
    let write = r#"query { updateGraph(path: "h") { addNode(time: 1, name: 99) { success } } }"#;
    let written = run_query(&schema, write).await;
    assert!(written.errors.is_empty(), "{:?}", written.errors);

    let moved = run_query(&schema, &move_query("nope", "h", true)).await;
    assert_eq!(moved.errors.len(), 1, "{:?}", moved.errors);
    assert_eq!(count_nodes(&data, "h").await, 6);
}

/// A move dropped while it waits for another handle to the graph, as when its client goes away,
/// still saves the writes the server held only in memory, and moves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_dropped_while_waiting_keeps_unsaved_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let TestSetup { data, schema } = setup_with_graphs(&[("g", graph(3))], tmp.path()).await;
    let write = r#"query { updateGraph(path: "g") { addNode(time: 1, name: 99) { success } } }"#;
    let written = run_query(&schema, write).await;
    assert!(written.errors.is_empty(), "{:?}", written.errors);
    let held = data.get_graph_for_test("g").await.unwrap();

    let moving = spawn_query(&schema, move_query("g", "m", false));
    let taken_out = async {
        while data.inner.cache.contains_key("g") {
            tokio::task::yield_now().await;
        }
    };
    timeout(Duration::from_secs(60), taken_out)
        .await
        .expect("the move never took the graph out of the cache");
    moving.abort();
    assert!(moving.await.unwrap_err().is_cancelled());
    drop(held);

    assert_eq!(count_nodes(&data, "g").await, 4);
    assert!(graphs_at(tmp.path(), &["m"]).is_empty());
}
