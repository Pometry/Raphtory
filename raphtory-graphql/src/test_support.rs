//! Shared GraphQL test scaffolding: schema/fixture builders and single-mutation
//! runners used by the integration-style tests in `lib.rs`. Gated by `#[cfg(test)]`
//! and only intended for in-crate consumers.

#![allow(dead_code)]

use crate::{
    auth::Access, auth_policy::AuthorizationPolicy, config::app_config::AppConfig, data::Data,
    model::App, versions::VersionsExtension,
};
use async_graphql::dynamic::Schema;
use dynamic_graphql::Request;
use raphtory::{
    db::api::{storage::storage::Args, view::MaterializedGraph},
    prelude::*,
    serialise::metadata::replace_graph_in_folder,
};
use raphtory_api::core::storage::graph_folder::{
    GraphFolder, GraphPaths, DIRTY_PATH, ROOT_RAPH_PATH,
};
use std::{
    collections::BTreeMap,
    fs,
    hash::{DefaultHasher, Hash, Hasher},
    path::{Path, PathBuf},
    sync::Arc,
};
use walkdir::WalkDir;

pub(crate) struct TestSetup {
    pub(crate) data: Data,
    pub(crate) schema: Schema,
}

pub(crate) async fn setup_with_graphs(
    graphs: &[(&str, MaterializedGraph)],
    work_dir: &Path,
) -> TestSetup {
    let data = Data::new(work_dir, &AppConfig::default(), Args::default());
    for (path, graph) in graphs {
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert(path, false)
            .unwrap();
        data.insert_graph(folder, graph.clone()).await.unwrap();
    }
    let schema = App::create_schema()
        .extension(VersionsExtension)
        .data(data.clone())
        .finish()
        .unwrap();
    TestSetup { data, schema }
}

pub(crate) async fn setup_with_policy(
    graphs: &[(&str, MaterializedGraph)],
    work_dir: &Path,
    policy: Arc<dyn AuthorizationPolicy>,
) -> TestSetup {
    let mut data = Data::new(work_dir, &AppConfig::default(), Args::default());
    for (path, graph) in graphs {
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert(path, false)
            .unwrap();
        data.insert_graph(folder, graph.clone()).await.unwrap();
    }
    data.set_auth_policy(policy);
    let schema = App::create_schema()
        .extension(VersionsExtension)
        .data(data.clone())
        .finish()
        .unwrap();
    TestSetup { data, schema }
}

pub(crate) async fn run_query(schema: &Schema, query: &str) -> async_graphql::Response {
    let req = Request::new(query).data(Access::Rw);
    schema.execute(req).await
}

pub(crate) async fn run_query_as_user(schema: &Schema, query: &str) -> async_graphql::Response {
    // No `Access::Rw` injected, so the policy decides allow/deny. `FakePolicy` resolves
    // permissions by path alone, so no identity needs to travel in the request.
    let req = Request::new(query);
    schema.execute(req).await
}

/// Assert that `path` is an existing directory that is NOT a graph folder
/// (no `ROOT_RAPH_PATH`) and contains no leftover `DIRTY_PATH` marker.
pub(crate) fn assert_is_namespace_dir(path: &Path) {
    assert!(path.is_dir(), "expected directory at {:?}", path);
    assert!(
        !path.join(ROOT_RAPH_PATH).exists(),
        "{:?} contains a graph metadata file ({}); expected a plain namespace directory",
        path,
        ROOT_RAPH_PATH,
    );
    assert!(
        !path.join(DIRTY_PATH).exists(),
        "{:?} contains a dirty marker ({}); expected a clean namespace directory",
        path,
        DIRTY_PATH,
    );
}

/// A graph with `count` nodes and no edges.
pub(crate) fn graph_with_nodes(count: u64) -> Graph {
    let graph = Graph::new();
    for node in 0..count {
        graph.add_node(0, node, NO_PROPS, None, None).unwrap();
    }
    graph
}

/// Writes versions `0..=last` of a graph at `root`, version k with `10 + k` nodes, and makes
/// `active` the active one. Every other version is finished inactive.
pub(crate) fn write_versions(root: &Path, last: u32, active: u32) {
    fs::create_dir_all(root).unwrap();
    graph_with_nodes(10).encode(root).unwrap();
    for version in 1..=last {
        let folder = GraphFolder::from(root).init_swap().unwrap();
        replace_graph_in_folder(
            &folder.data_path().unwrap(),
            graph_with_nodes(10 + version as u64),
        )
        .unwrap();
        folder.finish_inactive().unwrap();
    }
    GraphFolder::from(root).set_active_version(active).unwrap();
}

/// A hash of every file under `root`, by path.
pub(crate) fn hash_files(root: &Path) -> BTreeMap<PathBuf, u64> {
    WalkDir::new(root)
        .into_iter()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| {
            let mut hasher = DefaultHasher::new();
            fs::read(entry.path()).unwrap().hash(&mut hasher);
            (entry.path().to_path_buf(), hasher.finish())
        })
        .collect()
}
