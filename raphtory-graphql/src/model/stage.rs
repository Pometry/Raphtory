use crate::{
    data::{Data, ParquetPathError, WriteBlock},
    graph::GraphWithVectors,
    model::parse_json_schema,
    paths::ValidGraphPaths,
    rayon::{blocking_write, ComputeError},
    GQLError,
};
use async_graphql::Context;
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields, Result};
use parking_lot::Mutex;
use raphtory::{
    arrow_loader::df_loaders::edges::ColumnNames,
    db::api::view::{internal::InternalStorageOps, MaterializedGraph},
    errors::GraphError,
    io::parquet_loaders::{load_edges_from_parquet, load_nodes_from_parquet},
    prelude::StageOps,
};
use raphtory_storage::stage::Stage;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Debug, thiserror::Error)]
pub enum GqlStageError {
    #[error("Stage already finished")]
    AlreadyFinished,
    #[error("Staging requires a disk-backed graph")]
    NotDiskBacked,
    #[error("Skipped because an earlier load in this stage failed")]
    SkippedAfterPriorFailure,
    #[error("Stage discarded because a load failed")]
    DiscardedAfterLoadFailure,
    #[error("Graph {0} is being staged and will be replaced; retry once the stage finishes")]
    GraphBeingStaged(String),
    #[error(transparent)]
    ParquetPath(#[from] ParquetPathError),
    #[error(transparent)]
    Graph(#[from] GraphError),
}

/// A graph being staged: loads add to a staged copy, applied together on `finish`.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "StagedGraph")]
pub struct GqlStagedGraph {
    graph: Arc<Mutex<Option<StagedGraph>>>,
    load_failed: Arc<AtomicBool>,
    set_active_on_finish: bool,
}

#[ResolvedObjectFields]
impl GqlStagedGraph {
    /// Version number of the staged graph.
    pub async fn version(&self) -> Result<u32, GQLError> {
        let guard = self.graph.lock();
        let graph = guard.as_ref().ok_or(GqlStageError::AlreadyFinished)?;

        Ok(graph.version().map_err(GqlStageError::Graph)?)
    }

    /// Adds nodes from parquet data to the staged graph. Returns true on success;
    /// after a failed load, every later load in this stage fails too.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_nodes(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Path on the server to a parquet file or directory; must be under `parquet.allowed_paths`."
        )]
        data_path: String,
        #[graphql(desc = "The column name for the timestamps.")] time: String,
        #[graphql(desc = "The column name for the node IDs.")] id: String,
        #[graphql(
            desc = "A value to use as the node type for all nodes. Cannot be used in combination with `nodeTypeCol`."
        )]
        node_type: Option<String>,
        #[graphql(
            desc = "The node type column name. Cannot be used in combination with `nodeType`."
        )]
        node_type_col: Option<String>,
        #[graphql(desc = "List of node property column names.")] properties: Option<Vec<String>>,
        #[graphql(desc = "List of node metadata column names.")] metadata: Option<Vec<String>>,
        #[graphql(desc = "A JSON object of `{\"column_name\": column_type}` to cast columns to.")]
        schema: Option<String>,
        #[graphql(desc = "The column name for the secondary index.")] event_id: Option<String>,
        #[graphql(
            desc = "A value to use as the layer for all nodes. Cannot be used in combination with `layerCol`."
        )]
        layer: Option<String>,
        #[graphql(
            desc = "The node layer column name. Cannot be used in combination with `layer`."
        )]
        layer_col: Option<String>,
    ) -> Result<bool, GQLError> {
        if self.load_failed.load(Ordering::Relaxed) {
            return Err(GqlStageError::SkippedAfterPriorFailure)?;
        }

        let load_result = async {
            let data = ctx.data_unchecked::<Data>();

            // NOTE: skipping shared metadata for now until we figure out parsing of types
            let properties_owned = properties.unwrap_or_default();
            let metadata_owned = metadata.unwrap_or_default();
            let schema = parse_json_schema(schema.as_deref())?;
            let arced_schema = schema.map(Arc::new);
            let data_path = PathBuf::from(data_path);

            data.is_parquet_path_allowed(&data_path)?;
            let gql_stage = self.clone();

            blocking_write(move || {
                let property_strs: Vec<&str> =
                    properties_owned.iter().map(String::as_str).collect();
                let metadata_strs: Vec<&str> = metadata_owned.iter().map(String::as_str).collect();

                let guard = gql_stage.graph.lock();
                let graph = guard.as_ref().ok_or(GqlStageError::AlreadyFinished)?;

                load_nodes_from_parquet(
                    &graph.materialized_graph(),
                    &data_path,
                    &time,
                    event_id.as_deref(),
                    &id,
                    node_type.as_deref(),
                    node_type_col.as_deref(),
                    &property_strs,
                    &metadata_strs,
                    None,
                    layer.as_deref(),
                    layer_col.as_deref(),
                    None,
                    None,
                    true,
                    arced_schema,
                )
                .map_err(GqlStageError::Graph)
            })
            .await??;

            Ok::<(), GQLError>(())
        }
        .await;

        if load_result.is_err() {
            self.load_failed.store(true, Ordering::Relaxed);
        }

        load_result?;

        Ok(true)
    }

    /// Adds edges from parquet data to the staged graph. Returns true on success;
    /// after a failed load, every later load in this stage fails too.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_edges(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Path on the server to a parquet file or directory; must be under `parquet.allowed_paths`."
        )]
        data_path: String,
        #[graphql(desc = "The column name for the update timestamps.")] time: String,
        #[graphql(desc = "The column name for the source node IDs.")] src: String,
        #[graphql(desc = "The column name for the destination node IDs.")] dst: String,
        #[graphql(desc = "List of edge property column names.")] properties: Option<Vec<String>>,
        #[graphql(desc = "List of edge metadata column names.")] metadata: Option<Vec<String>>,
        #[graphql(desc = "A JSON object of `{\"column_name\": column_type}` to cast columns to.")]
        schema: Option<String>,
        #[graphql(desc = "The column name for the secondary index.")] event_id: Option<String>,
        #[graphql(
            desc = "A value to use as the layer for all edges. Cannot be used in combination with `layerCol`."
        )]
        layer: Option<String>,
        #[graphql(
            desc = "The edge layer column name. Cannot be used in combination with `layer`."
        )]
        layer_col: Option<String>,
    ) -> Result<bool, GQLError> {
        if self.load_failed.load(Ordering::Relaxed) {
            return Err(GqlStageError::SkippedAfterPriorFailure)?;
        }

        let load_result = async {
            let data = ctx.data_unchecked::<Data>();

            // NOTE: skipping shared metadata for now until we figure out parsing of types
            let properties_owned = properties.unwrap_or_default();
            let metadata_owned = metadata.unwrap_or_default();
            let schema = parse_json_schema(schema.as_deref())?;
            let arced_schema = schema.map(Arc::new);
            let data_path = PathBuf::from(data_path);

            data.is_parquet_path_allowed(&data_path)?;
            let gql_stage = self.clone();

            blocking_write(move || {
                let property_strs: Vec<&str> =
                    properties_owned.iter().map(String::as_str).collect();
                let metadata_strs: Vec<&str> = metadata_owned.iter().map(String::as_str).collect();

                let guard = gql_stage.graph.lock();
                let graph = guard.as_ref().ok_or(GqlStageError::AlreadyFinished)?;

                load_edges_from_parquet(
                    &graph.materialized_graph(),
                    &data_path,
                    ColumnNames::new(
                        time.as_str(),
                        event_id.as_deref(),
                        src.as_str(),
                        dst.as_str(),
                        layer_col.as_deref(),
                    ),
                    true,
                    &property_strs,
                    &metadata_strs,
                    None,
                    layer.as_deref(),
                    None,
                    arced_schema,
                )
                .map_err(GqlStageError::Graph)
            })
            .await??;

            Ok::<(), GQLError>(())
        }
        .await;

        if load_result.is_err() {
            self.load_failed.store(true, Ordering::Relaxed);
        }

        load_result?;

        Ok(true)
    }

    /// Promote the staged snapshot and reload the graph in the server cache.
    /// Returns true on success. If any load in this stage failed, the stage is
    /// discarded instead and this fails with an error.
    pub async fn finish(&self, ctx: &Context<'_>) -> Result<bool, GQLError> {
        let graph = self
            .graph
            .lock()
            .take()
            .ok_or(GqlStageError::AlreadyFinished)?;

        if self.load_failed.load(Ordering::Relaxed) {
            graph.discard().await?.map_err(GqlStageError::Graph)?;

            return Err(GqlStageError::DiscardedAfterLoadFailure)?;
        }

        let set_active = self.set_active_on_finish;
        let data = ctx.data_unchecked::<Data>().clone();

        data.stage_finish(graph, set_active).await?;

        Ok(true)
    }
}

impl GqlStagedGraph {
    pub(crate) async fn new(
        ctx: &Context<'_>,
        graph_path: String,
        set_active_on_finish: bool,
    ) -> Result<Self, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let source = data
            .get_graph_with_write_permission(ctx, &graph_path)
            .await?;
        let staged_graph = StagedGraph::new(data, source, set_active_on_finish).await?;

        Ok(Self {
            graph: Arc::new(Mutex::new(Some(staged_graph))),
            load_failed: Arc::new(AtomicBool::new(false)),
            set_active_on_finish,
        })
    }
}

pub(crate) struct StagedGraph {
    /// Cache pin for the graph being staged.
    source: GraphWithVectors,
    stage: Stage<MaterializedGraph>,
    write_block: Option<WriteBlock>,
}

impl StagedGraph {
    pub(crate) async fn new(
        data: &Data,
        source: GraphWithVectors,
        set_active: bool,
    ) -> Result<Self, GQLError> {
        if source.graph().disk_storage_path().is_none() {
            return Err(GqlStageError::NotDiskBacked)?;
        }

        // Writes would wait on the stage's read locks, then land on the version it replaces.
        let write_block = if set_active {
            Some(data.block_writes(&source).await?)
        } else {
            None
        };

        Ok(blocking_write(move || -> Result<_, GqlStageError> {
            let stage = source.graph().stage()?;
            Ok(StagedGraph {
                source,
                stage,
                write_block,
            })
        })
        .await??)
    }

    pub(crate) fn take_write_block(&mut self) -> Option<WriteBlock> {
        self.write_block.take()
    }

    pub(crate) fn graph_path(&self) -> &str {
        self.source.folder().local_path()
    }

    pub(crate) fn version(&self) -> Result<u32, GraphError> {
        self.stage.graph().version()
    }

    // Finalize the snapshot without promoting it to the active version.
    pub(crate) async fn finish(
        self,
    ) -> Result<Result<MaterializedGraph, GraphError>, ComputeError> {
        blocking_write(move || {
            // NOTE: We are dropping the source here and decrementing the pin count.
            let Self { stage, .. } = self;
            let set_active = false; // Don't promote to active version.

            stage.finish(set_active).map_err(GraphError::from)
        })
        .await
    }

    pub(crate) async fn discard(self) -> Result<Result<(), GraphError>, ComputeError> {
        blocking_write(move || {
            // NOTE: We are dropping the source here and decrementing the pin count.
            let Self { stage, .. } = self;

            stage.discard().map_err(GraphError::from)
        })
        .await
    }

    fn materialized_graph(&self) -> MaterializedGraph {
        self.stage.graph().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::StagedGraph;
    use crate::{
        config::app_config::AppConfig,
        data::Data,
        graph::GraphWithVectors,
        model::App,
        test_support::{run_query, setup_with_graphs},
    };
    use async_graphql::dynamic::Schema;
    use raphtory::{
        db::api::storage::storage::{Args, Extension, PersistenceStrategy},
        prelude::*,
    };
    use serde_json::{json, Value};
    use std::{path::Path, sync::mpsc, time::Duration};
    use tempfile::tempdir;
    use tokio::{sync::oneshot, time::timeout};

    fn add_node(path: &str, name: &str) -> String {
        format!(
            r#"{{ updateGraph(path: "{path}") {{ addNode(time: 1, name: "{name}") {{ success }} }} }}"#
        )
    }

    /// Server data holding an empty disk graph at each path.
    async fn data_with_graphs(work_dir: &Path, paths: &[&str]) -> Data {
        let data = Data::new(work_dir, &AppConfig::default(), Args::default());
        for path in paths {
            let folder = data
                .work_dir()
                .write()
                .await
                .validate_path_for_insert(path, false)
                .unwrap();
            let graph =
                Graph::new_at_path_with_config(&folder.graph_path().unwrap(), Args::default())
                    .unwrap();
            data.insert_graph(folder, graph.into()).await.unwrap();
        }
        data
    }

    async fn count_nodes(schema: &Schema, path: &str) -> Value {
        let res = run_query(
            schema,
            &format!(r#"{{ graph(path: "{path}") {{ countNodes }} }}"#),
        )
        .await;
        assert_eq!(res.errors, []);
        res.data.into_json().unwrap()["graph"]["countNodes"].clone()
    }

    #[tokio::test]
    async fn writes_during_an_activating_stage_are_refused_not_lost() {
        if !Extension::disk_storage_enabled() {
            return; // staging needs disk storage
        }
        let tmp_dir = tempdir().unwrap();
        let data = data_with_graphs(tmp_dir.path(), &["g", "other"]).await;
        let schema = App::create_schema().data(data.clone()).finish().unwrap();

        let source = data.get_graph_for_test("g").await.unwrap();
        let staged = StagedGraph::new(&data, source, true).await.unwrap();

        // Without the refusal this write waits on the stage and lands on the old version.
        let write = tokio::spawn({
            let schema = schema.clone();
            async move { run_query(&schema, &add_node("g", "during")).await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Reads of the staged graph and writes to other graphs carry on.
        assert_eq!(count_nodes(&schema, "g").await, json!(0));
        assert_eq!(run_query(&schema, &add_node("other", "n")).await.errors, []);

        data.stage_finish(staged, true).await.unwrap();
        let res = write.await.unwrap();
        assert_eq!(res.errors.len(), 1, "write during the stage was accepted");
        assert!(res.errors[0]
            .message
            .contains("retry once the stage finishes"));

        // Once the new version is active, writes land on it.
        assert_eq!(run_query(&schema, &add_node("g", "after")).await.errors, []);
        assert_eq!(count_nodes(&schema, "g").await, json!(1));
    }

    /// Server data and a handle to an empty graph `g`; needs no disk storage.
    async fn data_and_handle(work_dir: &Path) -> (Data, GraphWithVectors) {
        let data = setup_with_graphs(&[("g", Graph::new().into())], work_dir)
            .await
            .data;
        let handle = data.get_graph_for_test("g").await.unwrap();
        (data, handle)
    }

    #[tokio::test]
    async fn blocked_writes_are_refused_on_handles_already_out() {
        let tmp_dir = tempdir().unwrap();
        let (data, handle) = data_and_handle(tmp_dir.path()).await;
        let schema = App::create_schema().data(data.clone()).finish().unwrap();

        let block = data.block_writes(&handle).await.unwrap();
        assert!(handle.write(|| ()).await.is_err());
        assert_eq!(
            run_query(&schema, &add_node("g", "n")).await.errors.len(),
            1
        );
        assert!(data.block_writes(&handle).await.is_err());

        drop(block);
        assert!(handle.write(|| ()).await.is_ok());
        assert_eq!(run_query(&schema, &add_node("g", "n")).await.errors, []);
    }

    #[tokio::test]
    async fn blocking_writes_waits_for_a_running_write() {
        let tmp_dir = tempdir().unwrap();
        let (data, handle) = data_and_handle(tmp_dir.path()).await;

        let (started, has_started) = oneshot::channel();
        let (finish, may_finish) = mpsc::channel::<()>();
        let write = tokio::spawn({
            let handle = handle.clone();
            async move {
                let job = move || {
                    started.send(()).unwrap();
                    may_finish.recv().unwrap();
                };
                handle.write(job).await
            }
        });
        has_started.await.unwrap();

        let mut block = tokio::spawn({
            let (data, handle) = (data.clone(), handle.clone());
            async move { data.block_writes(&handle).await }
        });
        let waited = timeout(Duration::from_millis(500), &mut block).await;
        assert!(waited.is_err(), "writes blocked while one was running");
        // New writes are refused while the block waits.
        assert!(handle.write(|| ()).await.is_err());

        finish.send(()).unwrap();
        assert!(write.await.unwrap().is_ok());
        assert!(block.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn only_an_activating_stage_refuses_writes() {
        if !Extension::disk_storage_enabled() {
            return; // staging needs disk storage
        }
        let tmp_dir = tempdir().unwrap();
        let data = data_with_graphs(tmp_dir.path(), &["g"]).await;
        let handle = data.get_graph_for_test("g").await.unwrap();

        let staged = StagedGraph::new(&data, handle.clone(), false)
            .await
            .unwrap();
        assert!(handle.write(|| ()).await.is_ok());
        staged.discard().await.unwrap().unwrap();

        let staged = StagedGraph::new(&data, handle.clone(), true).await.unwrap();
        assert!(handle.write(|| ()).await.is_err());
        staged.discard().await.unwrap().unwrap();
        assert!(handle.write(|| ()).await.is_ok());
    }

    #[tokio::test]
    async fn dropping_an_unfinished_stage_allows_writes_again() {
        if !Extension::disk_storage_enabled() {
            return; // staging needs disk storage
        }
        let tmp_dir = tempdir().unwrap();
        let data = data_with_graphs(tmp_dir.path(), &["g"]).await;
        let schema = App::create_schema().data(data.clone()).finish().unwrap();

        let source = data.get_graph_for_test("g").await.unwrap();
        let staged = StagedGraph::new(&data, source, true).await.unwrap();
        assert_eq!(
            run_query(&schema, &add_node("g", "n")).await.errors.len(),
            1
        );

        drop(staged);
        assert_eq!(run_query(&schema, &add_node("g", "n")).await.errors, []);
    }
}
