use crate::{
    core_ops::CoreGraphOps,
    graph::{
        graph::{GraphStorage, Immutable},
        locked::ReadLockedGraph,
    },
    mutation::{addition_ops::InternalAdditionOps, MutationError},
    recovery_ops::RecoveryOps,
};
use db4_graph::{TemporalGraph, WriteLockedGraph};
use parking_lot::{lock_api::ArcMutexGuard, RawMutex};
use raphtory_api::{
    core::storage::graph_folder::{
        version, GraphFolder, GraphFolderError, GraphMetadata, GraphPaths, Metadata,
        WriteableGraphFolder,
    },
    ArcRwLockWriteGuard,
};
use raphtory_core::entities::LayerIds;
use storage::{
    error::StorageError,
    pages::GraphState,
    persist::{config::ConfigOps, control_file::ControlFileOps, strategy::PersistenceStrategy},
    wal::{GraphWalOps, WalOps},
    Config, Extension,
};
use thiserror::Error;

/// Wrapper around a graph that can buffer writes and apply them as an atomic operation.
pub struct Stage<G> {
    /// The staged graph that can accept writes.
    graph: G,

    /// The directory on disk that holds data for this stage.
    folder: WriteableGraphFolder,

    /// The graph being staged from.
    /// Read locks need to be held to prevent concurrent writes while staging.
    _src_graph: ReadLockedGraph,

    /// The directory of the graph this stage is based on.
    src_folder: GraphFolder,

    /// Version of the graph this stage is based on.
    src_version: u32,

    /// Event id of the graph this stage is based on.
    src_event_id: u64,

    /// Allows only one thread to stage the source graph at a time.
    _src_stage_guard: ArcMutexGuard<RawMutex, ()>,

    /// The bulk load write guard on the source graph.
    /// This prevents writes from reaching the source graph during a stage.
    src_bulk_load_guard: ArcRwLockWriteGuard<GraphState>,
}

/// Graphs that can be turned into a [`Stage`].
pub trait Stageable: CoreGraphOps + Sized {
    fn from_storage(src: &Self, storage: GraphStorage) -> Self;
}

impl<G: Stageable> Stage<G> {
    pub fn new(src: &G) -> Result<Self, StageError> {
        src.core_graph().stage(src)
    }

    /// Get a reference to the staged graph.
    ///
    /// WARNING: Cloning this reference is not advised as the clone points to
    /// a graph directory which may get discarded at any time.
    pub fn graph(&self) -> &G {
        &self.graph
    }

    /// Finalise all writes. When `set_active` is true, promote the staged graph
    /// as the new active graph.
    pub fn finish(self, set_active: bool) -> Result<G, StageError> {
        let Stage {
            graph,
            folder,
            src_folder,
            src_version,
            src_event_id,
            _src_graph,
            _src_stage_guard,
            mut src_bulk_load_guard,
        } = self;

        let storage = graph.core_graph();
        storage.flush()?;

        let src_meta = src_folder.read_graph_meta()?;

        let new_meta = Metadata {
            path: folder.relative_graph_path()?,
            meta: GraphMetadata {
                node_count: storage.unfiltered_num_nodes(&LayerIds::All),
                edge_count: storage.unfiltered_num_edges(&LayerIds::All),
                graph_type: src_meta.meta.graph_type,
                is_diskgraph: src_meta.meta.is_diskgraph,
            },
            src_version: Some(src_version),
            src_event_id: Some(src_event_id),
        };

        folder.write_graph_meta(new_meta)?;

        if set_active {
            let cleanup_old = false; // Keep the previous data folders around as archives.
            folder.finish(cleanup_old).map_err(StageError::Finish)?;

            // Mark the source graph as outdated, subsequent writes to it will fail.
            src_bulk_load_guard.outdated = true;
        } else {
            folder.finish_inactive().map_err(StageError::Finish)?;
        }

        Ok(graph)
    }

    /// Abandon this stage and cleanup its files on disk.
    pub fn discard(self) -> Result<(), StageError> {
        // Invoke drop so it can write to disk before the graph folder is removed.
        drop(self.graph);
        self.folder.discard().map_err(StageError::Discard)
    }
}

/// Flush pending writes and log a checkpoint, keeping the guard that blocks further writes.
fn flush_and_checkpoint(
    graph: &TemporalGraph,
    bulk_load: ArcRwLockWriteGuard<GraphState>,
) -> Result<ArcRwLockWriteGuard<GraphState>, StageError> {
    let mut write_locked_graph = WriteLockedGraph::new(graph, bulk_load);
    write_locked_graph.flush()?;

    // Since the graph is fully flushed to disk, we can safely log a checkpoint.
    // Nothing to redo prior to this checkpoint since everything is on disk.
    let redo_lsn = None;
    let wal = graph.extension().wal();
    let checkpoint_lsn = wal.log_checkpoint(redo_lsn)?;
    wal.flush(checkpoint_lsn)?;

    let control_file = graph.extension().control_file();
    control_file.set_checkpoint(checkpoint_lsn);
    control_file.save()?;

    Ok(write_locked_graph.into_bulk_load_guard())
}

impl GraphStorage {
    /// Flush and checkpoint the graph, blocking writes to it until the guard is dropped.
    pub fn block_writes(&self) -> Result<ArcRwLockWriteGuard<GraphState>, StageError> {
        let graph = self.mutable()?;
        let bulk_load = graph.storage().bulk_load_exclusive_arc();

        if bulk_load.outdated {
            return Err(StageError::Outdated);
        }

        flush_and_checkpoint(graph, bulk_load)
    }

    pub(crate) fn stage<G: Stageable>(self: &Self, src: &G) -> Result<Stage<G>, StageError> {
        let (src_graph, guard, bulk_load) = match self {
            GraphStorage::Unlocked(graph) => {
                let guard = graph.try_stage_guard().ok_or(StageError::InProgress)?;

                // Holding the bulk load guard blocks out writes during the stage.
                let bulk_load = graph.storage().bulk_load_exclusive_arc();
                if bulk_load.outdated {
                    return Err(StageError::Outdated);
                }

                let bulk_load = flush_and_checkpoint(graph, bulk_load)?;

                (ReadLockedGraph::new(graph.clone()), guard, bulk_load)
            }
            GraphStorage::Locked(locked_graph) => {
                let guard = locked_graph
                    .graph()
                    .try_stage_guard()
                    .ok_or(StageError::InProgress)?;

                // TODO: A write thread that is stalled by the read locks will prevent
                // the graph from being staged until the read locks are released.
                // Consider holding an exclusive bulk load guard on a ReadLockedGraph.
                let bulk_load = locked_graph
                    .graph()
                    .storage()
                    .try_bulk_load_exclusive_arc()
                    .ok_or(StageError::WritesInProgress)?;

                if bulk_load.outdated {
                    return Err(StageError::Outdated);
                }

                // Callers need to call flush themselves before staging a locked graph.
                if locked_graph.graph().is_dirty() {
                    return Err(StageError::DirtyGraph);
                }

                (locked_graph.clone(), guard, bulk_load)
            }
        };

        let src_path = src_graph
            .graph()
            .graph_dir()
            .ok_or(StageError::MissingGraphDir)?;

        let src_folder = GraphFolder::from_graph_path(src_path)?;
        let src_version = version(src_path)?;
        let src_event_id = src_graph.graph().read_event_id() as u64;

        let staged_folder = src_folder.clone().init_swap().map_err(StageError::Init)?;
        let staged_graph_path = staged_folder.graph_path().map_err(StageError::Init)?;

        // Copy existing flushed data to the staged graph to create a fork.
        src_graph.graph().copy_to(&staged_graph_path)?;

        // Load a fresh extension so that the staged graph has its own WAL, control file, etc.
        let config = Config::load_from_dir(&staged_graph_path)?;
        let extension = Extension::load(&staged_graph_path, config)?;

        let temporal_graph = TemporalGraph::load(staged_graph_path, extension)?;

        // There is nothing to recover because of the checkpoint, but the new WAL needs to point
        // to the end of the WAL stream for future writes.
        temporal_graph.run_recovery()?;
        let graph = G::from_storage(src, GraphStorage::from(temporal_graph));

        Ok(Stage {
            graph,
            folder: staged_folder,
            _src_graph: src_graph,
            src_folder,
            src_version,
            src_event_id,
            _src_stage_guard: guard,
            src_bulk_load_guard: bulk_load,
        })
    }
}

#[derive(Debug, Error)]
pub enum StageError {
    #[error(transparent)]
    GraphFolder(#[from] GraphFolderError),

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Immutable(#[from] Immutable),

    #[error(transparent)]
    Mutation(#[from] MutationError),

    #[error("graph directory is missing")]
    MissingGraphDir,

    #[error("graph is dirty, call flush() before stage()")]
    DirtyGraph,

    #[error("stage already in progress")]
    InProgress,

    #[error("graph has regular writes in progress")]
    WritesInProgress,

    #[error("graph has been replaced by a newer version")]
    Outdated,

    #[error("failed to initialise stage")]
    Init(#[source] GraphFolderError),

    #[error("failed to finish stage")]
    Finish(#[source] GraphFolderError),

    #[error("failed to discard stage")]
    Discard(#[source] GraphFolderError),
}
