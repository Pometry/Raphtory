use crate::{
    data::{Data, ParquetPathError},
    graph::GraphWithVectors,
    paths::ValidGraphPaths,
    permissions::require_graph_write,
    rayon::{blocking_write, ComputeError},
    GQLError,
};
use async_graphql::Context;
use dynamic_graphql::Result;
use parking_lot::Mutex;
use raphtory::{
    db::api::view::{internal::InternalStorageOps, MaterializedGraph},
    errors::GraphError,
    prelude::StageOps,
};
use raphtory_storage::stage::Stage;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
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
    #[error(transparent)]
    ParquetPath(#[from] ParquetPathError),
    #[error(transparent)]
    Graph(#[from] GraphError),
}

/// A stage in progress on a served graph; a server plugin exposes it over GraphQL.
#[derive(Clone)]
pub struct OpenStage {
    graph: Arc<Mutex<Option<StagedGraph>>>,
    load_failed: Arc<AtomicBool>,
    set_active_on_finish: bool,
}

impl OpenStage {
    /// Version number of the staged graph.
    pub fn version(&self) -> Result<u32, GQLError> {
        let guard = self.graph.lock();
        let graph = guard.as_ref().ok_or(GqlStageError::AlreadyFinished)?;

        Ok(graph.version().map_err(GqlStageError::Graph)?)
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

    /// Runs `load` on the staged graph; after a failure every later load fails too.
    pub async fn load<T: Send + 'static>(
        &self,
        load: impl FnOnce(MaterializedGraph) -> Result<T, GQLError> + Send + 'static,
    ) -> Result<T, GQLError> {
        if self.load_failed.load(Ordering::Relaxed) {
            return Err(GqlStageError::SkippedAfterPriorFailure)?;
        }

        let gql_stage = self.clone();
        let result = blocking_write(move || {
            let guard = gql_stage.graph.lock();
            let graph = guard.as_ref().ok_or(GqlStageError::AlreadyFinished)?;

            load(graph.materialized_graph())
        })
        .await
        .map_err(GQLError::from)
        .and_then(|result| result);

        if result.is_err() {
            self.load_failed.store(true, Ordering::Relaxed);
        }

        result
    }

    /// Begins a stage on a disk graph the caller may write to.
    pub async fn new(
        ctx: &Context<'_>,
        graph_path: String,
        set_active_on_finish: bool,
    ) -> Result<Self, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let source = data
            .get_graph_with_write_permission(ctx, &graph_path)
            .await?;

        if source.graph().disk_storage_path().is_none() {
            return Err(GqlStageError::NotDiskBacked)?;
        }

        let graph = blocking_write(move || -> Result<_, GqlStageError> {
            let stage = source.graph().stage()?;
            let staged_graph = StagedGraph { source, stage };

            Ok(Arc::new(Mutex::new(Some(staged_graph))))
        })
        .await??;

        Ok(Self {
            graph,
            load_failed: Arc::new(AtomicBool::new(false)),
            set_active_on_finish,
        })
    }
}

/// Sets the version served for a graph the caller may write to.
pub async fn set_active_version(
    ctx: &Context<'_>,
    graph_path: &str,
    version: u32,
) -> Result<(), GQLError> {
    let data = ctx.data_unchecked::<Data>();
    require_graph_write(ctx, &data.auth_policy, graph_path)?;
    data.set_active_version(graph_path, version).await
}

pub(crate) struct StagedGraph {
    /// Cache pin for the graph being staged.
    source: GraphWithVectors,
    stage: Stage<MaterializedGraph>,
}

impl StagedGraph {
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
