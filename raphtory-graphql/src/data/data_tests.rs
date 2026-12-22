//! Graph storage, permissions, path validation and extension behavior.

use super::{GraphWrite, InsertionError, ReadHold, WriteRefused};
use crate::{
    auth::Access,
    config::app_config::AppConfigBuilder,
    data::Data,
    model::App,
    paths::{
        mark_dirty, ExistingGraphFolder, PathValidationError, ValidGraphPaths, DIRTY_DIRECTORY,
    },
    server::GraphServer,
    test_support::{graph_with_nodes, hash_files, run_query, setup_with_graphs, write_versions},
    GQLError,
};
use async_graphql::{dynamic::Schema, UploadValue};
use dynamic_graphql::{Request, Variables};
use itertools::Itertools;
use raphtory::{
    db::api::{
        storage::storage::Args,
        view::{
            internal::{CoreGraphOps, InternalStorageOps},
            IntoDynamic, MaterializedGraph,
        },
    },
    errors::GraphError,
    prelude::*,
    serialise::metadata::replace_graph_in_folder,
};
use raphtory_api::core::storage::graph_folder::{
    GraphFolder, GraphFolderError, GraphPaths, DIRTY_PATH, ROOT_RAPH_PATH,
};
#[cfg(feature = "vectors")]
use raphtory_vectors::{
    custom::serve_custom_embedding, storage::OpenAIEmbeddings, template::DocumentTemplate,
    vectorisable::Vectorisable,
};
use std::{
    collections::HashMap,
    fs, io,
    io::Cursor,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};

fn create_graph_folder(path: &Path) {
    // Use empty graph to create folder structure
    fs::create_dir_all(path).unwrap();
    let graph = Graph::new();
    graph.encode(path).unwrap();
}

pub(crate) async fn save_graphs_to_work_dir(
    data: &Data,
    graphs: &HashMap<String, MaterializedGraph>,
) -> Result<(), InsertionError> {
    let work_dir = data.work_dir().write().await;
    for (name, graph) in graphs.iter() {
        let folder = work_dir.clone().validate_path_for_insert(name, true)?;
        data.insert_graph(folder, graph.clone()).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_waiting_load_is_not_held_by_a_hold_taken_after_it_arrived() {
    let reloads = super::HeldReloads::default();
    let first = reloads.hold("g");
    let mut waiting = std::pin::pin!(reloads.wait("g"));
    let poll = Duration::from_millis(50);
    assert!(tokio::time::timeout(poll, waiting.as_mut()).await.is_err());

    let second = reloads.hold("g");
    drop(first);
    tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the load goes ahead once the holds it found are gone");
    // a load arriving now does wait for the second hold
    let mut later = std::pin::pin!(reloads.wait("g"));
    assert!(tokio::time::timeout(poll, later.as_mut()).await.is_err());
    drop(second);
    tokio::time::timeout(Duration::from_secs(2), later)
        .await
        .expect("the later load goes ahead once the second hold is gone");
}

#[tokio::test]
async fn test_read_only_graphs_reject_mutations_and_serve_reads() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    let graph = Graph::new();
    graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
    let path = tmp_work_dir.path().join("g");
    fs::create_dir_all(&path).unwrap();
    graph.encode(&path).unwrap();

    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp_work_dir.path(), &config, Default::default());
    let served = data.get_graph_for_test("g").await.unwrap();
    let served = served.graph().clone().into_events().unwrap();
    assert_eq!(served.count_nodes(), 2);
    assert!(served.add_node(1, 3, NO_PROPS, None, None).is_err());

    let config = AppConfigBuilder::new().build();
    let data = Data::new(tmp_work_dir.path(), &config, Default::default());
    let served = data.get_graph_for_test("g").await.unwrap();
    let served = served.graph().clone().into_events().unwrap();
    assert!(served.add_node(1, 3, NO_PROPS, None, None).is_ok());
}

#[tokio::test]
async fn test_read_only_graphs_list_supersedes_read_only() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    for name in ["locked", "ns/locked", "open"] {
        let graph = Graph::new();
        graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
        let path = tmp_work_dir.path().join(name);
        fs::create_dir_all(&path).unwrap();
        graph.encode(&path).unwrap();
    }

    let config = AppConfigBuilder::new()
        .with_cache_read_only(true)
        .with_cache_read_only_graphs(Some(vec!["locked".into(), "/ns/locked/".into()]))
        .build();
    let data = Data::new(tmp_work_dir.path(), &config, Default::default());
    for (name, read_only) in [("locked", true), ("ns/locked", true), ("open", false)] {
        let served = data.get_graph_for_test(name).await.unwrap();
        let served = served.graph().clone().into_events().unwrap();
        assert_eq!(served.count_nodes(), 2);
        assert_eq!(
            served.add_node(1, 3, NO_PROPS, None, None).is_err(),
            read_only,
            "graph {name}"
        );
    }
}

#[tokio::test]
async fn test_other_spellings_of_a_graph_path_are_rejected() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    for name in ["locked", "ns/locked"] {
        let graph = Graph::new();
        graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
        let path = tmp_work_dir.path().join(name);
        fs::create_dir_all(&path).unwrap();
        graph.encode(&path).unwrap();
    }

    let config = AppConfigBuilder::new()
        .with_cache_read_only_graphs(Some(vec!["locked".into(), "ns/locked".into()]))
        .build();
    let data = Data::new(tmp_work_dir.path(), &config, Default::default());

    // Each of these would otherwise load the graph a second time, as writable.
    for (path, reason) in [
        ("locked/", "Trailing forward slash"),
        ("ns/locked/", "Trailing forward slash"),
        ("locked/.", "current dir"),
        ("locked/./", "Trailing forward slash"),
        ("ns/./locked", "current dir"),
    ] {
        let error = data.get_graph_for_test(path).await.err();
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains(reason), "path {path}: {error:?}");
    }
    for name in ["locked", "ns/locked"] {
        let served = data.get_graph_for_test(name).await.unwrap();
        let served = served.graph().clone().into_events().unwrap();
        assert!(served.add_node(1, 3, NO_PROPS, None, None).is_err());
    }

    // Nothing is created for a rejected new path either.
    for path in ["new/", "new/.", "ns/./new"] {
        let work_dir = data.work_dir().write().await;
        assert!(work_dir.validate_path_for_insert(path, false).is_err());
    }
    assert!(!tmp_work_dir.path().join("new").exists());
    assert!(!tmp_work_dir.path().join("ns/new").exists());
}

#[tokio::test]
async fn test_save_graphs_to_work_dir() {
    let tmp_work_dir = tempfile::tempdir().unwrap();

    let graph = Graph::new();
    graph.add_metadata([("name", "test_g")]).unwrap();
    graph
        .add_edge(0, 1, 2, [("name", "test_e1")], None)
        .unwrap();
    graph
        .add_edge(0, 1, 3, [("name", "test_e2")], None)
        .unwrap();

    let graph: MaterializedGraph = graph.into();

    let mut graphs = HashMap::new();

    graphs.insert("test_g".to_string(), graph);
    let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

    save_graphs_to_work_dir(&data, &graphs).await.unwrap();

    for graph in graphs.keys() {
        assert!(
            data.get_graph_unchecked(graph).await.is_ok(),
            "could not get {graph}"
        )
    }
}

fn write_graph(work_dir: &Path, name: &str) {
    let graph = Graph::new();
    graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
    let path = work_dir.join(name);
    fs::create_dir_all(&path).unwrap();
    graph.encode(&path).unwrap();
}

async fn create_graph(data: &Data, name: &str) -> Result<(), InsertionError> {
    let work_dir = data.work_dir().write().await;
    let folder = work_dir.clone().validate_path_for_insert(name, false)?;
    drop(work_dir);
    data.insert_graph(folder, Graph::new().into()).await
}

/// A crash in `delete_graph` after the folder is removed leaves a marker naming a missing
/// folder. It is cleared on the next lookup, and reads and creates work.
#[tokio::test]
async fn test_marker_for_a_deleted_graph_is_cleared() {
    for (folder, deleted) in [("", "g"), ("ns", "ns/g")] {
        let tmp = tempfile::tempdir().unwrap();
        let work_dir = tmp.path();
        for name in ["keep", "ns/nested", deleted] {
            write_graph(work_dir, name);
        }
        mark_dirty(&work_dir.join(deleted)).unwrap();
        fs::remove_dir_all(work_dir.join(deleted)).unwrap();

        let data = Data::new(work_dir, &Default::default(), Default::default());
        for name in ["keep", "ns/nested"] {
            data.get_graph_for_test(name).await.unwrap();
        }
        assert!(!work_dir.join(folder).join(DIRTY_DIRECTORY).exists());
        create_graph(&data, deleted).await.unwrap();
        create_graph(&data, "ns/h").await.unwrap();
        assert_eq!(data.get_all_graph_folders().await.count(), 4);
    }
}

/// A crash in `create_namespace` after the marker is written leaves it naming a folder that
/// was never made. It is cleared on the next lookup, and the namespace can then be created.
#[tokio::test]
async fn test_marker_for_a_namespace_never_created_is_cleared() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();
    write_graph(work_dir, "keep");
    mark_dirty(&work_dir.join("ns")).unwrap();

    let data = Data::new(work_dir, &Default::default(), Default::default());
    data.get_graph_for_test("keep").await.unwrap();
    assert!(!work_dir.join(DIRTY_DIRECTORY).exists());
    data.create_namespace("ns/inner").await.unwrap();
    data.get_namespace("ns/inner").await.unwrap();
    create_graph(&data, "ns/inner/g").await.unwrap();
}

/// While `deleteGraph` waits for a query still reading the graph, the server keeps answering
/// queries on other graphs.
// Holding TEST_SERIAL across awaits serialises tests that block the process-global pools.
#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn deleting_a_graph_in_use_does_not_stall_queries_on_other_graphs() {
    async fn gql(port: u16, query: &str) -> serde_json::Value {
        reqwest::Client::new()
            .post(format!("http://localhost:{port}/"))
            .json(&serde_json::json!({ "query": query }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
    const OTHER: &str = r#"{ graph(path: "other") { countNodes } }"#;
    const WRITE: &str =
        r#"{ updateGraph(path: "other") { addNode(time: 1, name: 7) { success } } }"#;

    let _serial = crate::rayon::TEST_SERIAL.lock();
    let work_dir = tempfile::tempdir().unwrap();
    // Two nodes a segment, so flushing "g" takes more jobs than there are compute threads.
    let args = Args::default().with_max_node_page_len(2);
    let server = GraphServer::new(work_dir.path().to_path_buf(), None, args.clone()).unwrap();
    let data = server.data().clone();
    let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
    for (name, nodes) in [("g", 4 * threads as u64), ("other", 1)] {
        // "g" gets the small segments in every build; the others are laid out on insert.
        let graph = if name == "g" {
            Graph::new_with_config(args.clone()).unwrap()
        } else {
            Graph::new()
        };
        for node in 0..nodes {
            graph.add_node(0, node, NO_PROPS, None, None).unwrap();
        }
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert(name, false)
            .unwrap();
        data.insert_graph(folder, graph.into()).await.unwrap();
    }
    let running = server.start_with_port(0).await.unwrap();
    let port = running.port();
    assert_eq!(gql(port, OTHER).await["data"]["graph"]["countNodes"], 1);

    // Stands in for a long query on "g": every segment read-locked.
    let reading = data
        .get_graph_for_test("g")
        .await
        .unwrap()
        .graph()
        .core_graph()
        .lock();
    let deleting =
        tokio::spawn(async move { gql(port, r#"mutation { deleteGraph(path: "g") }"#).await });
    sleep(Duration::from_millis(500)).await;
    let other = tokio::time::timeout(Duration::from_secs(10), gql(port, OTHER))
        .await
        .expect("a query on another graph waited for the delete");
    assert_eq!(other["data"]["graph"]["countNodes"], 1);
    let write = tokio::time::timeout(Duration::from_secs(10), gql(port, WRITE))
        .await
        .expect("a write to another graph waited for the delete");
    assert_eq!(write["data"]["updateGraph"]["addNode"]["success"], true);
    assert!(
        !deleting.is_finished(),
        "the delete did not wait for the reader"
    );

    drop(reading);
    let deleted = tokio::time::timeout(Duration::from_secs(30), deleting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(deleted["data"]["deleteGraph"], true);
    // Check the write can be flushed after the unrelated delete.
    let flushed = gql(port, r#"mutation { flush(graphPath: "other") }"#).await;
    assert_eq!(flushed["data"]["flush"], true);
    running.stop().await;
    running.wait().await.unwrap();
    // HTTP tasks may retain Data beyond the lifetime of this temporary directory.
    data.inner.cache.flush_and_clear();
}

/// Deleting a graph waits for its last other handle, and finishes once that is dropped. It
/// waits without the work dir lock, so a graph that is not in the cache still loads.
#[tokio::test]
async fn a_delete_finishes_once_the_last_other_handle_drops() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());
    let folder = data
        .work_dir()
        .write()
        .await
        .validate_path_for_insert("g", false)
        .unwrap();
    data.insert_graph(folder, Graph::new().into())
        .await
        .unwrap();
    create_graph_folder(&tmp_work_dir.path().join("cold"));
    let held = data.get_graph_for_test("g").await.unwrap();

    let deleting = tokio::spawn({
        let data = data.clone();
        async move { data.delete_graph("g").await }
    });
    sleep(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_secs(10), data.get_graph_for_test("cold"))
        .await
        .expect("loading another graph waited for the delete")
        .unwrap();
    assert!(
        !deleting.is_finished(),
        "the delete did not wait for the handle"
    );
    drop(held);
    tokio::time::timeout(Duration::from_secs(10), deleting)
        .await
        .expect("the delete never resumed after the handle dropped")
        .unwrap()
        .unwrap();
}

/// After remote-style mutations, an explicit persist must rewrite the
/// metadata sidecar so cache-miss namespace listings report true counts.
#[tokio::test]
async fn test_persist_refreshes_metadata_sidecar_counts() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

    // A fresh empty graph — its sidecar starts at 0 nodes / 0 edges.
    let path = "people";
    let folder = data
        .work_dir()
        .write()
        .await
        .validate_path_for_insert(path, false)
        .unwrap();
    let empty: MaterializedGraph = Graph::new().into();
    data.insert_graph(folder, empty).await.unwrap();

    // Remote-style mutations against the resident graph, without touching the sidecar.
    let graph = data.get_graph_for_test(path).await.unwrap();
    graph.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
    graph.add_node(0, "c", NO_PROPS, None, None).unwrap();
    graph.set_dirty(true);

    graph.persist().unwrap();

    // The persisted sidecar (what cache-miss listings read) must reflect the writes.
    let read_folder =
        ExistingGraphFolder::try_from(data.work_dir().read().await.into(), path).unwrap();
    let graph_meta = read_folder.graph_folder().read_graph_meta().unwrap();
    assert_eq!(
        graph_meta.meta.node_count, 3,
        "sidecar node_count stale after persist"
    );
    assert_eq!(
        graph_meta.meta.edge_count, 1,
        "sidecar edge_count stale after persist"
    );
}

/// Eviction (here via `flush_and_clear`) must also persist true counts —
/// regression guard now that eviction and explicit flush share `persist`.
#[tokio::test]
async fn test_eviction_persists_metadata_sidecar_counts() {
    let tmp_work_dir = tempfile::tempdir().unwrap();
    let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

    let path = "people";
    let folder = data
        .work_dir()
        .write()
        .await
        .validate_path_for_insert(path, false)
        .unwrap();
    let empty: MaterializedGraph = Graph::new().into();
    data.insert_graph(folder, empty).await.unwrap();

    let graph = data.get_graph_for_test(path).await.unwrap();
    graph.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
    graph.set_dirty(true);
    drop(graph);

    data.inner.cache.flush_and_clear();

    let read_folder =
        ExistingGraphFolder::try_from(data.work_dir().read().await.into(), path).unwrap();
    let graph_meta = read_folder.graph_folder().read_graph_meta().unwrap();
    assert_eq!(
        graph_meta.meta.node_count, 2,
        "sidecar node_count stale after eviction"
    );
    assert_eq!(
        graph_meta.meta.edge_count, 1,
        "sidecar edge_count stale after eviction"
    );
}

/// A vectorise that fails partway must not leave the graph without vectors, and the caller
/// has to be told: returning success while quietly dropping the index is how a live index
/// disappears with nothing in the response to explain it.
#[cfg(feature = "vectors")]
#[tokio::test]
async fn test_failed_vectorise_reports_and_keeps_the_index() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    fn template(prefix: &str) -> DocumentTemplate {
        DocumentTemplate {
            node_template: Some(format!("{prefix} {{{{ properties.doc }}}}")),
            edge_template: None,
        }
    }

    let tmp_work_dir = tempfile::tempdir().unwrap();
    let port = 1751;
    let name = "failing_vg";

    let graph = Graph::new();
    for node in ["alice", "bob"] {
        graph
            .add_node(0, node, [("doc", node.to_string())], None, None)
            .unwrap();
    }
    graph.encode(tmp_work_dir.path().join(name)).unwrap();

    let configs = AppConfigBuilder::new().build();
    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
    let embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(
            OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
            None,
        )
        .await
        .unwrap();
    data.vectorise_folder(name, &template("first"), model.clone())
        .await
        .unwrap();
    assert_eq!(
        search_hits(&data, name, "first alice").await,
        2,
        "the first vectorise should have indexed both nodes"
    );

    // the model is already resolved, so the failure lands on the embedding calls that the
    // vectorise itself makes rather than on setting the model up
    embedding_server.stop().await;

    let result = data
        .vectorise_folder(name, &template("second"), model)
        .await;
    assert!(
        result.is_err(),
        "a vectorise that could not embed must report the failure"
    );

    let graph = data.get_graph_unchecked(name).await.unwrap();
    assert!(
        graph.vectors().is_some(),
        "the graph must keep the vectors it had before the failed vectorise"
    );
    assert_eq!(
        search_hits(&data, name, "first alice").await,
        2,
        "the previous index must still answer after a failed vectorise"
    );
}

#[cfg(feature = "vectors")]
#[tokio::test]
async fn test_revectorise_removes_previous_generations() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    let tmp_work_dir = tempfile::tempdir().unwrap();
    let port = 1748;
    let name = "revectorised_vg";

    let graph = Graph::new();
    for node in ["alice", "bob"] {
        graph
            .add_node(0, node, [("doc", node.to_string())], None, None)
            .unwrap();
    }
    graph.encode(tmp_work_dir.path().join(name)).unwrap();

    let configs = AppConfigBuilder::new().build();
    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
    let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(
            OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
            None,
        )
        .await
        .unwrap();
    let template = DocumentTemplate {
        node_template: Some("{{ properties.doc }}".to_owned()),
        edge_template: None,
    };

    for _ in 0..3 {
        data.vectorise_folder(name, &template, model.clone())
            .await
            .unwrap();
    }

    let graph = data.get_graph_unchecked(name).await.unwrap();
    let db = graph
        .folder()
        .graph_folder()
        .vectors_path()
        .unwrap()
        .join("db");
    let mut tables: Vec<_> = fs::read_dir(db)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    tables.sort();
    assert_eq!(tables, ["edges_2.lance", "nodes_2.lance"]);
    assert_eq!(search_hits(&data, name, "alice").await, 2);
}

#[cfg(feature = "vectors")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_searches_survive_concurrent_revectorise_and_reload() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    let tmp_work_dir = tempfile::tempdir().unwrap();
    let port = 1747;
    let name = "raced_vg";
    let other = "evictor";

    let graph = Graph::new();
    for node in ["alice", "bob"] {
        graph
            .add_node(0, node, [("doc", node.to_string())], None, None)
            .unwrap();
    }
    graph.encode(tmp_work_dir.path().join(name)).unwrap();
    create_graph_folder(&tmp_work_dir.path().join(other));

    // capacity 1: reading `other` evicts the vectorised graph, so its next read reloads it
    let configs = AppConfigBuilder::new().with_cache_capacity(1).build();
    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
    let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(
            OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
            None,
        )
        .await
        .unwrap();
    let template = DocumentTemplate {
        node_template: Some("{{ properties.doc }}".to_owned()),
        edge_template: None,
    };
    data.vectorise_folder(name, &template, model.clone())
        .await
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|reader| {
            let (data, done) = (data.clone(), done.clone());
            tokio::spawn(async move {
                let mut searches = 0;
                while !done.load(Ordering::Relaxed) {
                    assert_eq!(search_hits(&data, name, "alice").await, 2);
                    if reader == 0 {
                        data.get_graph_unchecked(other).await.unwrap();
                    }
                    searches += 1;
                }
                searches
            })
        })
        .collect();

    let rounds = 10;
    for _ in 0..rounds {
        data.vectorise_folder(name, &template, model.clone())
            .await
            .unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.await.unwrap() > 0);
    }

    let graph = data.get_graph_unchecked(name).await.unwrap();
    let db = graph
        .folder()
        .graph_folder()
        .vectors_path()
        .unwrap()
        .join("db");
    let mut tables: Vec<_> = fs::read_dir(db)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    tables.sort();
    assert_eq!(
        tables,
        [
            format!("edges_{rounds}.lance"),
            format!("nodes_{rounds}.lance")
        ]
    );
    assert_eq!(search_hits(&data, name, "alice").await, 2);
}

/// Number of documents a similarity search returns for `text`.
#[cfg(feature = "vectors")]
async fn search_hits(data: &Data, path: &str, text: &str) -> usize {
    let graph = data.get_graph_unchecked(path).await.unwrap();
    let vectors = graph.vectors().expect("graph has no vectors");
    let embedding = vectors.embed_text(text).await.unwrap();
    vectors
        .nodes_by_similarity(&embedding, 10, None)
        .execute()
        .await
        .unwrap()
        .get_documents()
        .await
        .unwrap()
        .len()
}

/// Vectorising has to work on a graph whose index was loaded from disk by an earlier read,
/// which is what a restarted server does: something reads the graph, and only then does the
/// client re-vectorise it.
#[cfg(feature = "vectors")]
#[tokio::test]
async fn test_vectorise_after_reading_a_reloaded_graph() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    let tmp_work_dir = tempfile::tempdir().unwrap();
    let port = 1750;
    let name = "reloaded_vg";

    let graph = Graph::new();
    graph
        .add_node(0, name, [("doc", name.to_string())], None, None)
        .unwrap();
    graph.encode(tmp_work_dir.path().join(name)).unwrap();

    let configs = AppConfigBuilder::new().build();
    let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let template = DocumentTemplate {
        node_template: Some("{{ properties.doc }}".to_owned()),
        edge_template: None,
    };
    let embeddings = OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}"));

    // first server: builds and persists the index, then goes away
    {
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(embeddings.clone().into(), None)
            .await
            .unwrap();
        data.vectorise_folder(name, &template, model).await.unwrap();
    }

    // second server: the read loads the persisted index before anything else touches the
    // embedding cache, and the re-vectorise afterwards must still work
    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
    assert!(
        data.get_graph_unchecked(name)
            .await
            .unwrap()
            .vectors()
            .is_some(),
        "the persisted index should be loaded with the graph"
    );

    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(embeddings.into(), None)
        .await
        .unwrap();
    data.vectorise_folder(name, &template, model).await.unwrap();

    let graph = data.get_graph_unchecked(name).await.unwrap();
    let vectors = graph
        .vectors()
        .expect("the graph should still have vectors after re-vectorising");
    let embedding = vectors.embed_text(name).await.unwrap();
    let docs = vectors
        .nodes_by_similarity(&embedding, 1, None)
        .execute()
        .await
        .unwrap()
        .get_documents()
        .await
        .unwrap();
    assert!(!docs.is_empty(), "index is empty after re-vectorising");
}

/// A vectorised graph that gets evicted has to come back with a working index when it is
/// next read, because the vectors are reloaded from disk by a different code path than the
/// one that built them.
#[cfg(feature = "vectors")]
#[tokio::test]
async fn test_eviction_reloads_vectorised_graph() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    let tmp_work_dir = tempfile::tempdir().unwrap();
    let port = 1749;

    for name in ["test_vg", "test_vg2"] {
        let graph = Graph::new();
        graph
            .add_node(0, name, [("doc", name.to_string())], None, None)
            .unwrap();
        graph.encode(tmp_work_dir.path().join(name)).unwrap();
    }

    // capacity 1: reading either graph evicts the other, so the second read of each is a
    // reload from disk
    let configs = AppConfigBuilder::new().with_cache_capacity(1).build();
    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

    let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let template = DocumentTemplate {
        node_template: Some("{{ properties.doc }}".to_owned()),
        edge_template: None,
    };
    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(
            OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
            None,
        )
        .await
        .unwrap();

    for name in ["test_vg", "test_vg2"] {
        data.vectorise_folder(name, &template, model.clone())
            .await
            .unwrap();
    }

    // two passes: the first evicts what vectorising left cached, the second reads graphs
    // that can only have come back from disk
    for pass in 0..2 {
        for name in ["test_vg", "test_vg2"] {
            let graph = data.get_graph_unchecked(name).await.unwrap();
            let vectors = graph
                .vectors()
                .unwrap_or_else(|| panic!("pass {pass}: {name} came back without vectors"));
            let embedding = vectors.embed_text(name).await.unwrap();
            let docs = vectors
                .nodes_by_similarity(&embedding, 1, None)
                .execute()
                .await
                .unwrap()
                .get_documents()
                .await
                .unwrap();
            assert!(
                !docs.is_empty(),
                "pass {pass}: {name} reloaded with an empty index"
            );
            // the graph has to be dropped for the cache to be allowed to evict it
            drop(graph);
            assert_eq!(
                data.inner.cache.iter().count(),
                1,
                "pass {pass}: cache should hold only {name}, so the next read reloads"
            );
        }
    }
}

#[tokio::test]
async fn test_eviction() {
    let tmp_work_dir = tempfile::tempdir().unwrap();

    let graph = Graph::new();
    graph
        .add_edge(0, 1, 2, [("name", "test_e1")], None)
        .unwrap();
    graph
        .add_edge(0, 1, 3, [("name", "test_e2")], None)
        .unwrap();

    graph.encode(tmp_work_dir.path().join("test_g")).unwrap();
    graph.encode(tmp_work_dir.path().join("test_g2")).unwrap();

    let configs = AppConfigBuilder::new().with_cache_capacity(1).build();

    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

    assert!(!data.inner.cache.contains_key("test_g"));
    assert!(!data.inner.cache.contains_key("test_g2"));

    // Test size based eviction
    data.get_graph_unchecked("test_g2").await.unwrap();
    assert!(data.inner.cache.contains_key("test_g2"));
    assert!(!data.inner.cache.contains_key("test_g"));

    data.get_graph_unchecked("test_g").await.unwrap(); // wait for any eviction
    assert_eq!(data.inner.cache.iter().count(), 1);
}

#[tokio::test]
async fn test_get_graph_paths() {
    let temp_dir = tempfile::tempdir().unwrap();
    let work_dir = temp_dir.path();

    let g0_path = work_dir.join("g0");
    let g1_path = work_dir.join("g1");
    let g2_path = work_dir.join("shivam/investigations/2024-12-22/g2");
    let g3_path = work_dir.join("shivam/investigations/g3.with.dots"); // Graph
    let g4_path = work_dir.join("shivam/investigations/g4"); // Disk graph dir
    let g5_path = work_dir.join("shivam/investigations/g5"); // Empty dir
    let g6_path = work_dir.join("shivam/investigations/g6"); // File that is not a graph
    let g7_path = work_dir.join(".graph"); // Invalid hidden path

    // Users can create graphs with the names of marker files,
    // but the server should not confuse the parent dir as a graph.
    let g8_raph_path = work_dir.join("test/reserved/raph.json");
    let g8_dirty_path = work_dir.join("test/reserved/dirty.json");
    let g8_meta_path = work_dir.join("test/reserved/meta.json");

    create_graph_folder(&g0_path);
    create_graph_folder(&g1_path);
    create_graph_folder(&g2_path);
    create_graph_folder(&g3_path);
    create_graph_folder(&g4_path);
    create_graph_folder(&g7_path);
    create_graph_folder(&g8_raph_path);
    create_graph_folder(&g8_dirty_path);
    create_graph_folder(&g8_meta_path);

    // Empty, non-graph folder
    fs::create_dir_all(&g5_path).unwrap();

    // Simulate non-graph folder with random files
    fs::create_dir_all(&g6_path).unwrap();
    fs::write(g6_path.join("random-file"), "some-random-content").unwrap();

    let configs = AppConfigBuilder::new().with_cache_capacity(1).build();

    let data = Data::new(work_dir, &configs, Default::default());

    let paths = data
        .get_all_graph_folders()
        .await
        .map(|folder| folder.folder.root().to_path_buf())
        .collect_vec();

    assert_eq!(paths.len(), 8);
    assert!(paths.contains(&g0_path));
    assert!(paths.contains(&g1_path));
    assert!(paths.contains(&g2_path));
    assert!(paths.contains(&g3_path));
    assert!(paths.contains(&g4_path));
    assert!(paths.contains(&g8_raph_path));
    assert!(paths.contains(&g8_dirty_path));
    assert!(paths.contains(&g8_meta_path));

    assert!(!paths.contains(&g5_path)); // Empty folder is ignored
    assert!(!paths.contains(&g6_path)); // Non-graph folder is ignored
    assert!(!paths.contains(&g7_path)); // Hidden path is ignored

    assert!(data
        .get_graph_unchecked("shivam/investigations/2024-12-22/g2")
        .await
        .is_ok());
    assert!(data
        .get_graph_unchecked("test/reserved/raph.json")
        .await
        .is_ok());
    assert!(data
        .get_graph_unchecked("test/reserved/dirty.json")
        .await
        .is_ok());
    assert!(data
        .get_graph_unchecked("test/reserved/meta.json")
        .await
        .is_ok());

    for path in [
        "some/random/path",
        ".graph",
        // Cannot load internal directories as graphs.
        "shivam/investigations/g4/raph.json",
        "shivam/investigations/g4/data0/meta.json",
        "shivam/investigations/g4/data0/graph0",
    ] {
        assert!(data.get_graph_unchecked(path).await.is_err());
    }
}

#[tokio::test]
async fn test_drop_skips_write_when_graph_is_not_dirty() {
    let tmp_work_dir = tempfile::tempdir().unwrap();

    // Create two graphs and save them to disk
    let graph1 = Graph::new();
    graph1
        .add_edge(0, 1, 2, [("name", "test_e1")], None)
        .unwrap();
    graph1
        .add_edge(0, 1, 3, [("name", "test_e2")], None)
        .unwrap();

    let graph2 = Graph::new();
    graph2
        .add_edge(0, 2, 3, [("name", "test_e3")], None)
        .unwrap();
    graph2
        .add_edge(0, 2, 4, [("name", "test_e4")], None)
        .unwrap();

    let graph1_path = tmp_work_dir.path().join("test_graph1");
    let graph2_path = tmp_work_dir.path().join("test_graph2");
    graph1.encode(&graph1_path).unwrap();
    graph2.encode(&graph2_path).unwrap();

    // Record modification times before any operations
    let graph1_metadata = fs::metadata(&graph1_path).unwrap();
    let graph2_metadata = fs::metadata(&graph2_path).unwrap();
    let graph1_original_time = graph1_metadata.modified().unwrap();
    let graph2_original_time = graph2_metadata.modified().unwrap();

    let configs = AppConfigBuilder::new().with_cache_capacity(10).build();

    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

    let loaded_graph1 = data.get_graph_unchecked("test_graph1").await.unwrap();
    let loaded_graph2 = data.get_graph_unchecked("test_graph2").await.unwrap();

    // Disk-backed graphs track persistence separately. Check both graphs to detect unintended writes.
    if loaded_graph1.graph().disk_storage_path().is_some() {
        assert!(
            !loaded_graph1.is_dirty(),
            "Graph1 should not be dirty when loaded from disk"
        );
        assert!(
            !loaded_graph2.is_dirty(),
            "Graph2 should not be dirty when loaded from disk"
        );

        // Modify only graph1 to make it dirty
        loaded_graph1.set_dirty(true);
        assert!(
            loaded_graph1.is_dirty(),
            "Graph1 should be dirty after modification"
        );

        // Drop the Data instance - this should trigger serialization
        drop(data);

        // Check modification times after drop
        let graph1_metadata_after = fs::metadata(&graph1_path).unwrap();
        let graph2_metadata_after = fs::metadata(&graph2_path).unwrap();
        let graph1_modified_time = graph1_metadata_after.modified().unwrap();
        let graph2_modified_time = graph2_metadata_after.modified().unwrap();

        // Graph1 (dirty) modification time should be different
        assert_ne!(
            graph1_original_time, graph1_modified_time,
            "Graph1 (dirty) should have been written to disk on drop"
        );

        // Graph2 (not dirty) modification time should be the same
        assert_eq!(
            graph2_original_time, graph2_modified_time,
            "Graph2 (not dirty) should not have been written to disk on drop"
        );
    }
}

#[tokio::test]
async fn test_eviction_skips_write_when_graph_is_not_dirty() {
    let tmp_work_dir = tempfile::tempdir().unwrap();

    // Create two graphs and save them to disk
    let graph1 = Graph::new();
    graph1
        .add_edge(0, 1, 2, [("name", "test_e1")], None)
        .unwrap();
    graph1
        .add_edge(0, 1, 3, [("name", "test_e2")], None)
        .unwrap();

    let graph2 = Graph::new();
    graph2
        .add_edge(0, 2, 3, [("name", "test_e3")], None)
        .unwrap();
    graph2
        .add_edge(0, 2, 4, [("name", "test_e4")], None)
        .unwrap();

    let graph1_path = tmp_work_dir.path().join("test_graph1");
    let graph2_path = tmp_work_dir.path().join("test_graph2");
    graph1.encode(&graph1_path).unwrap();
    graph2.encode(&graph2_path).unwrap();

    // Record modification times before any operations
    let graph1_metadata = fs::metadata(&graph1_path).unwrap();
    let graph2_metadata = fs::metadata(&graph2_path).unwrap();
    let graph1_original_time = graph1_metadata.modified().unwrap();
    let graph2_original_time = graph2_metadata.modified().unwrap();

    // Create cache with time to idle 3 seconds to force eviction
    let configs = AppConfigBuilder::new().with_cache_capacity(10).build();

    let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

    // Load first graph
    let loaded_graph1 = data.get_graph_unchecked("test_graph1").await.unwrap();
    assert!(
        !loaded_graph1.is_dirty(),
        "Graph1 should not be dirty when loaded from disk"
    );

    // Modify graph1 to make it dirty
    loaded_graph1.set_dirty(true);
    assert!(
        loaded_graph1.is_dirty(),
        "Graph1 should be dirty after modification"
    );

    // Load second graph
    println!("Loading second graph");
    let loaded_graph2 = data.get_graph_unchecked("test_graph2").await.unwrap();
    assert!(
        !loaded_graph2.is_dirty(),
        "Graph2 should not be dirty when loaded from disk"
    );

    // Sleep to trigger eviction
    sleep(Duration::from_secs(3)).await;

    // Disk-backed graphs track persistence separately. Check both graphs to detect unintended writes.
    if loaded_graph1.graph().disk_storage_path().is_some() {
        // Check modification times after eviction
        let graph1_metadata_after = fs::metadata(&graph1_path).unwrap();
        let graph2_metadata_after = fs::metadata(&graph2_path).unwrap();
        let graph1_modified_time = graph1_metadata_after.modified().unwrap();
        let graph2_modified_time = graph2_metadata_after.modified().unwrap();

        // Graph1 (dirty) modification time should be different
        assert_ne!(
            graph1_original_time, graph1_modified_time,
            "Graph1 (dirty) should have been written to disk on eviction"
        );

        // Graph2 (not dirty) modification time should be the same
        assert_eq!(
            graph2_original_time, graph2_modified_time,
            "Graph2 (not dirty) should not have been written to disk on eviction"
        );
    }
}

/// Serves `version` of the graph at `path`.
pub(crate) async fn swap(data: &Data, path: &str, version: u32) -> Result<(), GQLError> {
    data.replace_graph_with_version(path, version).await
}

fn read_only_data(work_dir: &Path, capacity: u64) -> Data {
    let config = AppConfigBuilder::new()
        .with_cache_read_only(true)
        .with_cache_capacity(capacity)
        .build();
    Data::new(work_dir, &config, Default::default())
}

fn cached_versions(data: &Data, path: &str) -> Vec<u32> {
    data.inner
        .cache
        .iter()
        .filter_map(|((p, v), _)| v.filter(|_| p == path))
        .sorted()
        .collect()
}

#[tokio::test]
async fn old_version_is_a_cache_entry() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 3, 3);
    let data = read_only_data(tmp.path(), 8);

    let old = data.get_graph_version("g", Some(1)).await.unwrap();
    assert_eq!(old.folder().version(), 1);
    assert_eq!(old.graph().count_nodes(), 11);
    assert_eq!(cached_versions(&data, "g"), [1]);

    let active = data.get_graph_version("g", Some(3)).await.unwrap();
    let unversioned = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(active.folder().version(), 3);
    // The active entry is served, never a second handle under (g, Some(3)).
    assert_eq!(unversioned.ref_count(), 3);
    assert_eq!(cached_versions(&data, "g"), [1]);

    assert!(matches!(
        data.get_graph_version("g", Some(9)).await,
        Err(GQLError::GraphError(GraphError::GraphFolder(
            GraphFolderError::VersionNotFound(9)
        )))
    ));
}

#[tokio::test]
async fn read_only_swap_preserves_readers_until_delete_can_finish() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 0);
    let data = read_only_data(tmp.path(), 8);

    let held = data.get_graph_for_test("g").await.unwrap();
    let view = held.graph().clone().into_dynamic();
    timeout(Duration::from_secs(2), swap(&data, "g", 1))
        .await
        .expect("a read-only swap must not wait for readers")
        .unwrap();

    assert_eq!(view.count_nodes(), 10);
    assert_eq!(held.graph().count_nodes(), 10);
    let active = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(active.graph().count_nodes(), 11);
    drop(active);
    drop(held);

    // The view outlives its active handle. A delete must still wait for it.
    let root = tmp.path().join("g");
    let mut deleting = Box::pin(data.delete_graph("g"));
    assert!(timeout(Duration::from_millis(200), &mut deleting)
        .await
        .is_err());
    assert!(!hash_files(&root.join("data0")).is_empty());
    assert_eq!(view.count_nodes(), 10);
    drop(view);
    timeout(Duration::from_secs(5), deleting)
        .await
        .expect("delete should resume once the old view is dropped")
        .unwrap();
    assert!(!root.exists());
}

#[tokio::test]
async fn rollback_to_any_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    // Version 4 is finished inactive and newer than the others.
    write_versions(&root, 4, 3);
    let data = read_only_data(tmp.path(), 8);

    for version in [0, 2, 0, 1, 4] {
        swap(&data, "g", version).await.unwrap();
        let served = data.get_graph_for_test("g").await.unwrap();
        assert_eq!(served.graph().count_nodes(), 10 + version as usize);
        assert_eq!(served.folder().version(), version);
        assert_eq!(root.active_version().unwrap(), version);
    }
}

#[tokio::test]
async fn a_read_hold_serves_reads_while_writes_follow_the_active_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let data = read_only_data(tmp.path(), 8);
    let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
    let answer = hold.clone();
    data.work_dir()
        .set_read_hold(move |path, _| {
            assert_eq!(path, "g");
            *answer.lock()
        })
        .unwrap();

    swap(&data, "g", 2).await.unwrap();
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(read.folder().version(), 1);
    let active = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(active.folder().version(), 2);
    assert_eq!(root.active_version().unwrap(), 2);
    drop((read, active));

    *hold.lock() = None;
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(read.folder().version(), 2);
    drop(read);

    *hold.lock() = Some(ReadHold::Hidden);
    for version in [None, Some(0)] {
        assert!(matches!(
            data.get_graph_version("g", version).await,
            Err(GQLError::Validation(
                PathValidationError::GraphNotExistsError(_)
            ))
        ));
    }
    swap(&data, "g", 0).await.unwrap();
    assert_eq!(root.active_version().unwrap(), 0);
    data.delete_graph("g").await.unwrap();
    assert!(!root.exists());
}

#[tokio::test]
async fn a_read_gate_refuses_a_named_version_as_if_it_did_not_exist() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 3, 3);
    let data = read_only_data(tmp.path(), 8);
    let refused = Arc::new(parking_lot::Mutex::new(vec![2, 3]));
    let asked = refused.clone();
    data.work_dir()
        .set_read_gate(move |path, version| {
            assert_eq!(path, "g");
            !asked.lock().contains(&version)
        })
        .unwrap();

    for version in [2, 3] {
        assert!(matches!(
            data.get_graph_version("g", Some(version)).await,
            Err(GQLError::GraphError(GraphError::GraphFolder(
                GraphFolderError::VersionNotFound(v)
            ))) if v == version
        ));
    }
    let old = data.get_graph_version("g", Some(1)).await.unwrap();
    assert_eq!(old.folder().version(), 1);
    // a read that names no version is not asked about
    let active = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(active.folder().version(), 3);
    drop((old, active));

    refused.lock().clear();
    for version in [2, 3] {
        let read = data.get_graph_version("g", Some(version)).await.unwrap();
        assert_eq!(read.folder().version(), version);
    }
}

#[tokio::test]
async fn update_graph_reads_what_a_read_hold_gives() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 2, 2);
    let data = read_only_data(tmp.path(), 8);
    let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
    let answer = hold.clone();
    data.work_dir()
        .set_read_hold(move |_, _| *answer.lock())
        .unwrap();
    let schema = App::create_schema().data(data).finish().unwrap();
    let query = r#"{ updateGraph(path: "g") { graph { countNodes } } }"#;

    let read = run_query(&schema, query).await;
    assert!(read.errors.is_empty(), "{read:?}");
    let count = &read.data.into_json().unwrap()["updateGraph"]["graph"]["countNodes"];
    assert_eq!(count, 11);
    // node 11 is only in the active version 2
    let node = |id| {
        format!(r#"{{ updateGraph(path: "g") {{ node(name: {id}) {{ node {{ name }} }} }} }}"#)
    };
    let read = run_query(&schema, &node(10)).await;
    assert!(read.errors.is_empty(), "{read:?}");
    let read = run_query(&schema, &node(11)).await;
    assert!(!read.errors.is_empty(), "{read:?}");

    *hold.lock() = Some(ReadHold::Hidden);
    let read = run_query(&schema, query).await;
    assert!(!read.errors.is_empty(), "{read:?}");
}

#[tokio::test]
async fn writable_graph_swap_unchanged() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 0);
    let data = Data::new(
        tmp.path(),
        &AppConfigBuilder::new().build(),
        Default::default(),
    );

    let held = data.get_graph_for_test("g").await.unwrap();
    let swapping = data.clone();
    let swap = tokio::spawn(async move { swap(&swapping, "g", 1).await });
    sleep(Duration::from_millis(300)).await;
    assert!(!swap.is_finished(), "a writable swap waits for its readers");
    drop(held);
    timeout(Duration::from_secs(5), swap)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(matches!(
        data.get_graph_version("g", Some(0)).await,
        Err(GQLError::VersionUnsupported {
            version: 0,
            active: 1,
            ..
        })
    ));
    let active = data.get_graph_version("g", Some(1)).await.unwrap();
    assert_eq!(active.graph().count_nodes(), 11);
    let active = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(active.graph().count_nodes(), 11);
}

#[tokio::test]
async fn delete_waits_for_a_reader_of_an_older_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 1, 1);
    let data = read_only_data(tmp.path(), 8);
    let reader = data.get_graph_version("g", Some(0)).await.unwrap();

    let mut deleting = Box::pin(data.delete_graph("g"));
    assert!(timeout(Duration::from_millis(200), &mut deleting)
        .await
        .is_err());
    assert!(root.join("data0").is_dir());
    assert_eq!(reader.graph().count_nodes(), 10);
    drop(reader);

    timeout(Duration::from_secs(5), deleting)
        .await
        .expect("the delete should resume once the reader finishes")
        .unwrap();
    assert!(!root.exists());
}

#[tokio::test]
async fn delete_forgets_cached_versions() {
    let tmp = tempfile::tempdir().unwrap();
    let data = read_only_data(tmp.path(), 8);
    for path in ["g", "ns/g"] {
        let root = tmp.path().join(path);
        write_versions(&root, 1, 1);
        assert_eq!(
            data.get_graph_version(path, Some(0))
                .await
                .unwrap()
                .graph()
                .count_nodes(),
            10
        );
        assert_eq!(cached_versions(&data, path), [0]);

        if path == "g" {
            data.delete_graph(path).await.unwrap();
        } else {
            let namespace = data.get_namespace("ns").await.unwrap();
            let descendants = namespace.get_all_children().collect::<Vec<_>>();
            data.delete_namespace(namespace, &descendants)
                .await
                .unwrap();
        }
        assert!(cached_versions(&data, path).is_empty());

        fs::create_dir_all(&root).unwrap();
        graph_with_nodes(20).encode(&root).unwrap();
        assert_eq!(
            data.get_graph_version(path, Some(0))
                .await
                .unwrap()
                .graph()
                .count_nodes(),
            20
        );
    }
}

#[tokio::test]
async fn overwrite_removes_the_whole_previous_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let data = read_only_data(tmp.path(), 8);
    for (overwrite, nodes) in [(false, 10), (true, 20)] {
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert("g", overwrite)
            .unwrap();
        data.insert_graph(folder, graph_with_nodes(nodes).into())
            .await
            .unwrap();
    }

    let root = tmp.path().join("g");
    assert_eq!(root.all_versions().unwrap(), vec![1]);
    assert!(root.replaced().unwrap().is_none());
    assert!(data.get_graph_version("g", Some(0)).await.is_err());
    let graph = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(graph.graph().count_nodes(), 20);
}

#[tokio::test]
async fn a_version_picker_numbers_a_new_graph_and_an_overwrite_or_refuses_them() {
    let tmp = tempfile::tempdir().unwrap();
    let data = read_only_data(tmp.path(), 8);
    let (refused, next) = (Arc::new(AtomicBool::new(false)), AtomicU32::new(7));
    let refusing = refused.clone();
    data.work_dir()
        .set_version_picker(move |_| {
            if refusing.load(Ordering::Acquire) {
                return Err(io::Error::other("no number for this graph"));
            }
            Ok(next.fetch_add(1, Ordering::AcqRel))
        })
        .unwrap();
    let root = tmp.path().join("g");
    for version in [7, 8] {
        let work_dir = data.work_dir().write().await;
        let folder = work_dir.validate_path_for_insert("g", true).unwrap();
        let inserted = data.insert_graph(folder, graph_with_nodes(10).into());
        inserted.await.unwrap();
        assert_eq!(root.all_versions().unwrap(), vec![version]);
    }

    refused.store(true, Ordering::Release);
    for path in ["g", "new"] {
        let work_dir = data.work_dir().write().await;
        let error = work_dir.validate_path_for_insert(path, true);
        let error = error.unwrap_err().to_string();
        assert!(error.contains("no number for this graph"), "{error}");
        assert!(!error.contains("corrupted"), "{error}");
    }
    assert_eq!(root.all_versions().unwrap(), vec![8]);
    assert!(!root.join(DIRTY_PATH).exists());
    assert!(!tmp.path().join("new").exists());
}

/// Overwrites the graph at `path` with one of `nodes` nodes, sent as a graph or as bytes.
pub(crate) async fn overwrite(data: &Data, path: &str, nodes: u64, as_bytes: bool) {
    let work_dir = data.work_dir().write().await;
    let folder = work_dir.validate_path_for_insert(path, true).unwrap();
    if !as_bytes {
        let graph = graph_with_nodes(nodes).into();
        return data.insert_graph(folder, graph).await.unwrap();
    }
    let encoded = tempfile::tempdir().unwrap();
    graph_with_nodes(nodes).encode(encoded.path()).unwrap();
    let mut bytes = Cursor::new(Vec::new());
    let zipped = GraphFolder::from(encoded.path()).zip_from_folder(&mut bytes);
    zipped.unwrap();
    bytes.set_position(0);
    data.insert_graph_as_bytes(folder, bytes).await.unwrap();
}

/// A read-only graph "g" at versions 0 to 2, 1 active and held for readers, that overwrites
/// keep. Returns the hold, to change.
pub(crate) fn kept_on_overwrite(
    work_dir: &Path,
) -> (Data, Arc<parking_lot::Mutex<Option<ReadHold>>>) {
    write_versions(&work_dir.join("g"), 2, 1);
    let data = read_only_data(work_dir, 8);
    data.work_dir()
        .set_overwrite_keep(|path| {
            assert_eq!(path, "g");
            Ok(Some(1))
        })
        .unwrap();
    let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
    let answer = hold.clone();
    data.work_dir()
        .set_read_hold(move |_, _| *answer.lock())
        .unwrap();
    (data, hold)
}

#[tokio::test]
async fn an_overwrite_keeps_the_version_the_hook_names_until_it_is_resolved() {
    for as_bytes in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        let (data, hold) = kept_on_overwrite(tmp.path());

        overwrite(&data, "g", 20, as_bytes).await;
        assert_eq!(root.all_versions().unwrap(), [0, 1, 2, 3]);
        assert_eq!(root.active_version().unwrap(), 3);
        let held = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(held.folder().version(), 1);
        assert_eq!(held.graph().count_nodes(), 11);
        drop(held);

        assert!(matches!(
            root.set_active_version(1),
            Err(GraphFolderError::VersionReplaced(1))
        ));
        assert_eq!(root.active_version().unwrap(), 3);

        *hold.lock() = None;
        let resolved = data.resolve_replaced("g", 1, Some(3), |listed| {
            assert_eq!(listed, [0, 1, 2, 3]);
            vec![0, 1, 2]
        });
        assert!(resolved.await.unwrap());
        assert_eq!(root.all_versions().unwrap(), [3]);
        assert!(root.replaced().unwrap().is_none());
        let again = data.resolve_replaced("g", 1, Some(3), |_| unreachable!());
        assert!(!again.await.unwrap());
        let read = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(read.graph().count_nodes(), 20);
    }
}

/// A read given a version by a read hold waits, like any other, while reloads are held.
#[tokio::test]
async fn a_read_at_a_held_version_waits_while_reloads_are_held() {
    let tmp = tempfile::tempdir().unwrap();
    let (data, _hold) = kept_on_overwrite(tmp.path());
    let reloads = data.hold_reloads("g");
    let mut read = std::pin::pin!(data.get_graph_version("g", None));
    let waited = tokio::time::timeout(std::time::Duration::from_millis(100), &mut read);
    assert!(waited.await.is_err());
    drop(reloads);
    assert_eq!(read.await.unwrap().folder().version(), 1);
}

#[tokio::test]
async fn an_overwrite_that_is_abandoned_leaves_the_replaced_graph_whole() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, _hold) = kept_on_overwrite(tmp.path());
    let before = hash_files(&root);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);

    overwrite(&data, "g", 20, false).await;
    for version in [0, 1, 2] {
        assert!(root.join(format!("data{version}")).is_dir(), "{version}");
    }

    let abandoned = data.resolve_replaced("g", 1, Some(1), |listed| {
        listed.iter().copied().filter(|v| *v > 2).collect()
    });
    assert!(abandoned.await.unwrap());
    assert_eq!(root.active_version().unwrap(), 1);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert_eq!(hash_files(&root), before);
    assert!(root.replaced().unwrap().is_none());
    for version in [0, 1, 2] {
        let read = data.get_graph_version("g", Some(version)).await.unwrap();
        assert_eq!(read.graph().count_nodes(), 10 + version as usize);
    }
    let active = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(active.folder().version(), 1);
}

#[tokio::test]
async fn an_overwrite_that_is_accepted_removes_the_replaced_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2, 3]);

    *hold.lock() = None;
    let accepted = data.resolve_replaced("g", 1, Some(3), |listed| {
        listed.iter().copied().filter(|v| *v < 3).collect()
    });
    assert!(accepted.await.unwrap());
    assert_eq!(root.all_versions().unwrap(), [3]);
    for version in [0, 1, 2] {
        assert!(!root.join(format!("data{version}")).exists(), "{version}");
    }
    assert!(root.replaced().unwrap().is_none());
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(read.graph().count_nodes(), 20);
}

#[tokio::test]
async fn a_keep_hook_error_refuses_an_overwrite_and_is_not_asked_for_a_new_graph() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 0, 0);
    let data = read_only_data(tmp.path(), 8);
    data.work_dir()
        .set_overwrite_keep(|path| {
            assert_eq!(path, "g");
            Err(io::Error::other("an earlier overwrite is pending"))
        })
        .unwrap();
    let work_dir = data.work_dir().write().await;
    let error = work_dir.validate_path_for_insert("g", true).unwrap_err();
    let error = error.to_string();
    assert!(error.contains("an earlier overwrite is pending"), "{error}");
    assert_eq!(root.all_versions().unwrap(), [0]);
    assert!(!root.join(DIRTY_PATH).exists());

    let work_dir = data.work_dir().write().await;
    let folder = work_dir.validate_path_for_insert("new", true).unwrap();
    let inserted = data.insert_graph(folder, graph_with_nodes(10).into());
    inserted.await.unwrap();
}

#[tokio::test]
async fn an_overwrite_keeps_what_the_hook_names_as_it_finishes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let data = read_only_data(tmp.path(), 8);
    let asked = Arc::new(AtomicU32::new(0));
    let counted = asked.clone();
    data.work_dir()
        .set_overwrite_keep(move |_| {
            // the version served moves from 1 to 2 during the build
            Ok(Some(counted.fetch_add(1, Ordering::AcqRel) + 1))
        })
        .unwrap();
    overwrite(&data, "g", 20, false).await;
    assert_eq!(asked.load(Ordering::Acquire), 2);
    assert_eq!(
        root.replaced().unwrap().map(|replaced| replaced.kept),
        Some(2)
    );
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2, 3]);
}

#[tokio::test]
async fn resolving_back_to_the_kept_version_undoes_an_overwrite_and_its_stages() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, _hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;
    let staged = GraphFolder::from(&root).init_swap().unwrap();
    replace_graph_in_folder(&staged.data_path().unwrap(), graph_with_nodes(30)).unwrap();
    staged.finish_inactive().unwrap();
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2, 3, 4]);
    drop(data.get_graph_unchecked("g").await.unwrap());

    let resolved = data.resolve_replaced("g", 1, Some(1), |_| vec![3, 4]);
    assert!(resolved.await.unwrap());
    assert_eq!(root.active_version().unwrap(), 1);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert!(root.replaced().unwrap().is_none());
    let active = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(active.folder().version(), 1);
    assert_eq!(active.graph().count_nodes(), 11);
}

#[tokio::test]
async fn cancelling_resolution_keeps_the_graph_claim_until_disk_cleanup_finishes() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, _hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;

    let (entered, cleaning) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let barrier = parking_lot::Mutex::new(Some((entered, resume)));
    let resolver = data.clone();
    let calls = AtomicU32::new(0);
    let task = tokio::spawn(async move {
        resolver
            .resolve_replaced("g", 1, Some(1), move |_| {
                // Stop the worker during its final selection, while it owns both locks.
                if calls.fetch_add(1, Ordering::Relaxed) == 1 {
                    let (entered, resume) = barrier.lock().take().unwrap();
                    entered.send(()).unwrap();
                    let _ = resume.blocking_recv();
                }
                vec![3]
            })
            .await
    });
    let limit = Duration::from_secs(10);
    timeout(limit, cleaning).await.unwrap().unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let claimed = data.claim_graph("g").is_none();
    let locked = data.work_dir().lock.try_read().is_err();
    release.send(()).unwrap();
    assert!(claimed, "a writer could claim the graph during cleanup");
    assert!(locked, "a reader could open the graph during cleanup");

    let claim = timeout(limit, data.claim_lock("g").lock_owned())
        .await
        .unwrap();
    drop(claim);
    assert_eq!(root.active_version().unwrap(), 1);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert!(root.replaced().unwrap().is_none());
    let reopened = timeout(limit, data.get_graph_unchecked("g"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reopened.folder().version(), 1);
    assert_eq!(reopened.graph().count_nodes(), 11);
}

#[tokio::test]
async fn resolving_with_no_active_version_leaves_the_pointer_where_a_swap_moved_it() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;
    let reader = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(reader.folder().version(), 1);
    *hold.lock() = None;
    let resolver = data.clone();
    let resolving =
        tokio::spawn(async move { resolver.resolve_replaced("g", 1, None, |_| vec![1]).await });
    // the resolve waits for the reader of 1 while a stage moves the pointer to 4
    sleep(Duration::from_millis(200)).await;
    let staged = GraphFolder::from(&root).init_swap().unwrap();
    replace_graph_in_folder(&staged.data_path().unwrap(), graph_with_nodes(30)).unwrap();
    staged.finish_inactive().unwrap();
    swap(&data, "g", 4).await.unwrap();
    assert!(!resolving.is_finished());
    drop(reader);

    assert!(resolving.await.unwrap().unwrap());
    assert_eq!(root.active_version().unwrap(), 4);
    assert_eq!(root.all_versions().unwrap(), [0, 2, 3, 4]);
    assert!(root.replaced().unwrap().is_none());
}

#[tokio::test]
async fn resolving_fails_rather_than_waits_while_the_graph_is_claimed() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (data, _hold) = kept_on_overwrite(tmp.path());
    overwrite(&data, "g", 20, false).await;
    // Long work on the folder holds the claim and the graph for as long as it runs.
    let claim = data.claim_graph("g").unwrap();
    let staged_from = data.get_graph_unchecked("g").await.unwrap();
    let resolving = data.resolve_replaced("g", 1, Some(1), |_| vec![3]);
    let resolved = timeout(Duration::from_secs(10), resolving).await;
    let error = resolved.expect("not waited for").unwrap_err();
    assert!(matches!(error, GQLError::GraphClaimed { .. }), "{error}");
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2, 3]);
    assert!(root.replaced().unwrap().is_some());

    drop((claim, staged_from));
    let resolved = data.resolve_replaced("g", 1, Some(1), |_| vec![3]);
    assert!(resolved.await.unwrap());
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
}

#[tokio::test]
async fn many_readers_many_versions_back_to_back_swaps() {
    const LAST: u32 = 11;
    const CAPACITY: usize = 4;
    const READERS: usize = 16;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, LAST, 0);
    // Everything but the active pointer must stay unchanged.
    let version_files = || {
        let mut files = hash_files(&root);
        files.remove(&root.join(ROOT_RAPH_PATH));
        files
    };
    let before = version_files();
    let data = read_only_data(tmp.path(), CAPACITY as u64);
    let held = data.get_graph_for_test("g").await.unwrap();

    let readers = (0..READERS)
        .map(|task| {
            let data = data.clone();
            tokio::spawn(async move {
                for i in 0..40 {
                    let version = (task * 7 + i * 13) as u32 % (LAST + 1);
                    let exact = (i % 2 == 0).then_some(version);
                    let read = data.get_graph_version("g", exact).await.unwrap();
                    let served = read.folder().version();
                    if i % 2 == 0 {
                        assert_eq!(served, version);
                    }
                    assert_eq!(read.graph().count_nodes(), 10 + served as usize);
                }
            })
        })
        .collect_vec();

    let swapper = {
        let data = data.clone();
        tokio::spawn(async move {
            for i in 0..60u32 {
                let version = (i * 5 + 3) % (LAST + 1);
                timeout(Duration::from_secs(2), swap(&data, "g", version))
                    .await
                    .expect("a read-only swap must not wait for readers")
                    .unwrap();
            }
        })
    };

    let sampler = {
        let data = data.clone();
        tokio::spawn(async move {
            loop {
                // Entries in use are pinned, so in-flight readers can overshoot the capacity.
                assert!(data.inner.cache.iter().count() <= CAPACITY + READERS);
                sleep(Duration::from_millis(50)).await;
            }
        })
    };

    swapper.await.unwrap();
    for reader in readers {
        reader.await.unwrap();
    }
    assert!(!sampler.is_finished(), "the sampler failed");
    sampler.abort();
    assert_eq!(held.graph().count_nodes(), 10);
    drop(held);

    assert!(data.inner.cache.iter().count() <= CAPACITY);
    assert_eq!(version_files(), before);
}

#[tokio::test]
async fn a_claim_is_one_per_path() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("ns/g"), 0, 0);
    let data = read_only_data(tmp.path(), 8);

    let claim = data.claim_graph("ns/g").unwrap();
    assert!(data.claim_graph("ns/g").is_none());
    drop(claim);
    let claim = data.claim_graph("ns/g").unwrap();

    let namespace = data.get_namespace("ns").await.unwrap();
    let descendants = namespace.get_all_children().collect::<Vec<_>>();
    let error = data
        .delete_namespace(namespace, &descendants)
        .await
        .unwrap_err();
    assert!(matches!(error, GQLError::GraphClaimed { .. }), "{error}");
    assert!(tmp.path().join("ns/g").join(ROOT_RAPH_PATH).is_file());
    drop(descendants); // they hold the work dir read lock

    let replacing = data.clone();
    let replace =
        tokio::spawn(async move { drop(replacing.write_work_dir_replacing("ns/g").await) });
    sleep(Duration::from_millis(300)).await;
    assert!(
        !replace.is_finished(),
        "a delete or overwrite waits for the claim"
    );
    drop(claim);
    timeout(Duration::from_secs(5), replace)
        .await
        .unwrap()
        .unwrap();

    // A replace waiting for a reader holds no claim, so a claim is not refused meanwhile.
    let reader = data.get_graph_for_test("ns/g").await.unwrap();
    let replacing = data.clone();
    let replace =
        tokio::spawn(async move { drop(replacing.write_work_dir_replacing("ns/g").await) });
    sleep(Duration::from_millis(300)).await;
    assert!(!replace.is_finished(), "the replace waits for the reader");
    drop(data.claim_graph("ns/g").unwrap());
    drop(reader);
    timeout(Duration::from_secs(5), replace)
        .await
        .unwrap()
        .unwrap();

    // A gate that starts to refuse during the wait ends it, with the graph still in use.
    let refuse = Arc::new(AtomicBool::new(false));
    let refused = refuse.clone();
    data.work_dir()
        .set_write_gate(move |_, _| match refused.load(Ordering::Relaxed) {
            true => Err(WriteRefused::Unsupported),
            false => Ok(()),
        })
        .unwrap();
    let reader = data.get_graph_for_test("ns/g").await.unwrap();
    let claim = data.claim_graph("ns/g").unwrap();
    let replacing = data.clone();
    let delete = tokio::spawn(async move { replacing.delete_graph_checked("ns/g").await });
    sleep(Duration::from_millis(300)).await;
    assert!(!delete.is_finished(), "the delete waits for the claim");
    refuse.store(true, Ordering::Relaxed);
    drop(claim);
    let deleted = timeout(Duration::from_secs(5), delete).await.unwrap();
    assert!(matches!(
        deleted.unwrap(),
        Err(GQLError::WriteUnsupported { .. })
    ));
    assert!(data.get_cached_graph("ns/g").await.is_some());
    let namespace = data.get_namespace("ns").await.unwrap();
    let descendants = namespace.get_all_children().collect::<Vec<_>>();
    let deleted = data.delete_namespace(namespace, &descendants).await;
    assert!(matches!(deleted, Err(GQLError::WriteUnsupported { .. })));
    assert!(tmp.path().join("ns/g").join(ROOT_RAPH_PATH).is_file());
    drop(reader);
}

#[cfg(feature = "vectors")]
#[tokio::test]
async fn index_folder_rejects_a_swapped_graph() {
    fn fake_embedding(text: &str) -> Vec<f32> {
        vec![text.len() as f32, 1.0]
    }

    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 0);
    let data = read_only_data(tmp.path(), 8);
    let port = 1768;
    let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
    let model = data
        .inner
        .vector_cache
        .resolve()
        .await
        .unwrap()
        .openai(
            OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
            None,
        )
        .await
        .unwrap();
    let template = DocumentTemplate {
        node_template: Some("node".to_owned()),
        edge_template: None,
    };

    let swapping = data.clone();
    let result = data
        .index_folder("g", move |graph, path| async move {
            // The swap lands while version 0 is being indexed.
            swap(&swapping, "g", 1).await.unwrap();
            Ok(graph.vectorise(model, template, Some(&path), true).await?)
        })
        .await;
    let error = result.expect_err("vectors of version 0 must not be attached");
    assert!(
        error.to_string().contains("simultaneous mutation"),
        "{error}"
    );

    let kept = data
        .inner
        .cache
        .get("g")
        .expect("the swapped-in entry is kept");
    assert_eq!(kept.folder().version(), 1);

    let active = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(active.folder().version(), 1);
    assert!(active.vectors().is_none());
}

#[tokio::test]
async fn a_graph_made_writable_serves_no_old_version() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 1);
    let data = read_only_data(tmp.path(), 8);
    let reader = data.get_graph_version("g", Some(0)).await.unwrap();
    data.set_writable("g", true);
    assert!(matches!(
        data.get_graph_version("g", Some(0)).await,
        Err(GQLError::VersionUnsupported { version: 0, .. })
    ));
    let delete = data.delete_graph("g");
    tokio::pin!(delete);
    assert!(timeout(Duration::from_millis(100), &mut delete)
        .await
        .is_err());
    assert!(tmp.path().join("g/data0").is_dir());
    assert_eq!(reader.graph().count_nodes(), 10);
    drop(reader);
    timeout(Duration::from_secs(5), delete)
        .await
        .unwrap()
        .unwrap();
    assert!(!tmp.path().join("g").exists());
}

#[tokio::test]
async fn set_writable_flips_a_served_graph_from_its_next_open() {
    let tmp = tempfile::tempdir().unwrap();
    create_graph_folder(&tmp.path().join("g"));
    let data = read_only_data(tmp.path(), 8);
    let version = data
        .get_graph_for_test("g")
        .await
        .unwrap()
        .folder()
        .version();
    let writable = |data: Data| async move {
        let served = data.get_graph_for_test("g").await.unwrap();
        let served = served.graph().clone().into_events().unwrap();
        served.add_node(1, 3, NO_PROPS, None, None).is_ok()
    };
    assert!(!writable(data.clone()).await);

    data.set_writable("g", true);
    assert!(
        !writable(data.clone()).await,
        "an open handle keeps its mode"
    );
    swap(&data, "g", version).await.unwrap();
    assert!(writable(data.clone()).await);

    data.set_writable("g", false);
    swap(&data, "g", version).await.unwrap();
    assert!(!writable(data.clone()).await);
    let served = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(
        served.graph().count_nodes(),
        1,
        "the writable handle's write is kept"
    );
}

type Rule = fn(&str, GraphWrite) -> Result<(), WriteRefused>;

/// Mutation root fields, each with a call and the path the gate is asked about (aliases included).
const MUTATIONS: &[(&str, &str, &str)] = &[
    (
        "newGraph",
        r#"newGraph(path: "new", graphType: EVENT)"#,
        "new",
    ),
    ("deleteGraph", r#"deleteGraph(path: "g/")"#, "g"),
    (
        "moveGraph",
        r#"moveGraph(path: "g/", newPath: "moved")"#,
        "g",
    ),
    (
        "copyGraph",
        r#"copyGraph(path: "g", newPath: "copy")"#,
        "copy",
    ),
    (
        "uploadGraph",
        r#"uploadGraph(path: "up", graph: $file, overwrite: false)"#,
        "up",
    ),
    (
        "createNamespace",
        r#"createNamespace(path: "newns")"#,
        "newns",
    ),
    ("deleteNamespace", r#"deleteNamespace(path: "ns")"#, "ns"),
    (
        "createSubgraph",
        r#"createSubgraph(parentPath: "g", nodes: ["a"], newPath: "sub", overwrite: false)"#,
        "sub",
    ),
    ("flush", r#"flush(graphPath: "g/")"#, "g"),
];

/// `MutableGraph` fields, each with a call made through `updateGraph(path: "g")`.
const UPDATES: &[(&str, &str)] = &[
    ("graph", "graph { countNodes }"),
    ("node", r#"node(name: "a") { success }"#),
    ("addNode", r#"addNode(time: 1, name: "b") { success }"#),
    (
        "createNode",
        r#"createNode(time: 1, name: "b") { success }"#,
    ),
    ("addNodes", r#"addNodes(nodes: [{name: "b"}])"#),
    ("edge", r#"edge(src: "a", dst: "b") { success }"#),
    (
        "addEdge",
        r#"addEdge(time: 1, src: "a", dst: "b") { success }"#,
    ),
    ("addEdges", r#"addEdges(edges: [{src: "a", dst: "b"}])"#),
    (
        "deleteEdge",
        r#"deleteEdge(time: 1, src: "a", dst: "b") { success }"#,
    ),
    (
        "addProperties",
        r#"addProperties(t: 1, properties: [{key: "k", value: {i64: 1}}])"#,
    ),
    (
        "addMetadata",
        r#"addMetadata(properties: [{key: "k", value: {i64: 1}}])"#,
    ),
    (
        "updateMetadata",
        r#"updateMetadata(properties: [{key: "k", value: {i64: 1}}])"#,
    ),
    ("flush", "flush"),
    ("indexedProperties", "indexedProperties"),
];

fn mutation_request(name: &str, call: &str) -> Request {
    if name != "uploadGraph" {
        return Request::new(format!("mutation {{ {call} }}"));
    }
    let mut request = Request::new(format!("mutation($file: Upload!) {{ {call} }}"))
        .variables(Variables::from_json(serde_json::json!({ "file": null })));
    let file = UploadValue {
        filename: "g".into(),
        content_type: None,
        content: tempfile::tempfile().unwrap(),
    };
    request.set_upload("variables.file", file);
    request
}

async fn run_json(schema: &Schema, request: impl Into<Request>) -> serde_json::Value {
    let response = schema.execute(request.into().data(Access::Rw)).await;
    serde_json::to_value(response).unwrap()
}

async fn field_names(schema: &Schema, type_name: &str) -> Vec<String> {
    let query = format!(r#"{{ __type(name: "{type_name}") {{ fields {{ name }} }} }}"#);
    let response = run_json(schema, query).await;
    let fields = response["data"]["__type"]["fields"].as_array().unwrap();
    let names = fields
        .iter()
        .map(|f| f["name"].as_str().unwrap().to_owned());
    names.sorted().collect()
}

#[tokio::test]
async fn a_write_gate_is_asked_before_every_write_and_its_refusal_changes_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let g = Graph::new();
    g.add_node(0, "a", NO_PROPS, None, None).unwrap();
    let graphs = [
        ("g", g.into()),
        ("dst", Graph::new().into()),
        ("ns/h", Graph::new().into()),
    ];
    let setup = setup_with_graphs(&graphs, tmp.path()).await;
    let (data, schema) = (setup.data, setup.schema);
    let refuse_all: Rule = |_, write| {
        Err(match write {
            GraphWrite::Update => WriteRefused::Elsewhere,
            GraphWrite::Flush | GraphWrite::Other => WriteRefused::Unsupported,
        })
    };
    let rule = Arc::new(parking_lot::Mutex::new(refuse_all));
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (gate_rule, gate_calls) = (rule.clone(), calls.clone());
    data.work_dir()
        .set_write_gate(move |path, write| {
            gate_calls.lock().push((path.to_owned(), write));
            (gate_rule.lock())(path, write)
        })
        .unwrap();
    let take_calls = || std::mem::take(&mut *calls.lock());
    let before = hash_files(tmp.path());

    // A new field fails here until it is listed.
    let listed = |names: Vec<&str>| names.into_iter().map(str::to_owned).sorted().collect_vec();
    let mutations = MUTATIONS.iter().map(|(name, ..)| *name).collect();
    assert_eq!(field_names(&schema, "MutRoot").await, listed(mutations));
    let updates = UPDATES.iter().map(|(name, _)| *name).collect();
    assert_eq!(field_names(&schema, "MutableGraph").await, listed(updates));

    for (name, call, path) in MUTATIONS {
        let response = run_json(&schema, mutation_request(name, call)).await;
        let code = &response["errors"][0]["extensions"]["code"];
        assert_eq!(code, "WRITE_UNSUPPORTED", "{name}: {response}");
        let kind = match *name {
            "flush" => GraphWrite::Flush,
            _ => GraphWrite::Other,
        };
        assert_eq!(take_calls(), vec![(path.to_string(), kind)], "{name}");
    }
    for (name, call) in UPDATES {
        let query = format!(r#"{{ updateGraph(path: "g") {{ {call} }} }}"#);
        let response = run_json(&schema, query).await;
        let code = &response["errors"][0]["extensions"]["code"];
        assert_eq!(code, "WRITE_ELSEWHERE", "{name}: {response}");
        assert_eq!(
            take_calls(),
            vec![("g".to_owned(), GraphWrite::Update)],
            "{name}"
        );
    }
    let response = run_json(&schema, r#"{ graph(path: "g") { exportTo(path: "dst") } }"#).await;
    assert_eq!(
        response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
        "{response}"
    );
    assert_eq!(take_calls(), vec![("dst".to_owned(), GraphWrite::Other)]);
    assert_eq!(hash_files(tmp.path()), before);
    assert_eq!(
        data.get_graph_for_test("g")
            .await
            .unwrap()
            .graph()
            .count_nodes(),
        1
    );

    *rule.lock() = |_, _| Err(WriteRefused::Busy);
    let busy = run_json(&schema, r#"mutation { deleteGraph(path: "g") }"#).await;
    assert_eq!(busy["errors"][0]["extensions"]["code"], "GRAPH_BUSY");
    assert_eq!(
        busy["errors"][0]["message"],
        "a write to g is still pending; retry once it commits"
    );
    assert_eq!(take_calls(), vec![("g".to_owned(), GraphWrite::Other)]);
    assert_eq!(hash_files(tmp.path()), before);

    // Updates pass while every other write is refused: the nested flush is asked too.
    *rule.lock() = |_, write| match write {
        GraphWrite::Update => Ok(()),
        GraphWrite::Flush | GraphWrite::Other => Err(WriteRefused::Unsupported),
    };
    let added = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "b") { success } } }"#;
    let response = run_json(&schema, added).await;
    assert_eq!(
        response["data"]["updateGraph"]["addNode"]["success"], true,
        "{response}"
    );
    assert_eq!(take_calls(), vec![("g".to_owned(), GraphWrite::Update)]);
    let response = run_json(&schema, r#"{ updateGraph(path: "g") { flush } }"#).await;
    assert_eq!(
        response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
        "{response}"
    );
    let asked = take_calls();
    assert_eq!(
        asked,
        [("g", GraphWrite::Update), ("g", GraphWrite::Flush)].map(|(p, w)| (p.to_owned(), w))
    );

    // A namespace delete asks about every graph in it before anything is removed.
    *rule.lock() = |path, _| match path {
        "ns/h" => Err(WriteRefused::Unsupported),
        _ => Ok(()),
    };
    let response = run_json(&schema, r#"mutation { deleteNamespace(path: "ns") }"#).await;
    assert_eq!(
        response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
        "{response}"
    );
    assert_eq!(
        take_calls().last(),
        Some(&("ns/h".to_owned(), GraphWrite::Other))
    );
    assert!(tmp.path().join("ns/h").exists());
    assert!(data.get_graph_for_test("ns/h").await.is_ok());

    // A namespace is asked about before it is created, and before it is deleted.
    *rule.lock() = |_, _| Ok(());
    let asked = ("made".to_owned(), GraphWrite::Other);
    for mutation in ["createNamespace", "deleteNamespace"] {
        let request = format!(r#"mutation {{ {mutation}(path: "made") }}"#);
        let response = run_json(&schema, request).await;
        assert!(response["errors"].is_null(), "{response}");
        assert!(take_calls().contains(&asked));
    }
    assert!(!tmp.path().join("made").exists());
}

#[tokio::test]
async fn check_write_runs_the_write_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let data = Data::new(
        tmp.path(),
        &AppConfigBuilder::new().build(),
        Default::default(),
    );
    assert!(data.check_write("g", GraphWrite::Update).is_ok());
    data.work_dir()
        .set_write_gate(|_, _| Err(WriteRefused::Elsewhere))
        .unwrap();
    assert!(matches!(
        data.check_write("g", GraphWrite::Update),
        Err(GQLError::WriteElsewhere { graph }) if graph == "g"
    ));
}
