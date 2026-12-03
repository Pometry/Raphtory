use crate::{
    generic_t_props::GenericTProps,
    generic_time_ops::{
        AdditionCellsRef, DeletionCellsRef, EdgeAdditionCellsRef, GenericTimeOps,
        PropAdditionCellsRef,
    },
    pages::{
        GraphStore, ReadLockedGraphStore, edge_store::ReadLockedEdgeStorage,
        node_store::ReadLockedNodeStorage,
    },
    persist::{
        config::ConfigOps,
        strategy::{NoOpStrategy, PersistenceStrategy},
    },
    resolver::mapping_resolver::MappingResolver,
    segments::{
        edge::{
            entry::{MemEdgeEntry, MemEdgeRef},
            segment::EdgeSegmentView,
        },
        graph_prop::entry::{MemGraphPropEntry, MemGraphPropRef},
        node::{
            entry::{MemNodeEntry, MemNodeRef},
            segment::NodeSegmentView,
        },
        node_type_index::MemNodeTypeEntry,
    },
};
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use raphtory_api::{
    ArcRwLockReadGuard, ArcRwLockWriteGuard,
    core::entities::{EID, VID},
};
use segments::{
    edge::segment::MemEdgeSegment, graph_prop::GraphPropSegmentView, node::segment::MemNodeSegment,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

pub mod api;
pub mod dir;
pub mod generic_t_props;
pub mod generic_time_ops;
pub mod pages;
pub mod persist;
pub mod properties;
pub mod resolver;
pub mod segments;
pub mod state;
pub mod transaction;
pub mod utils;
pub mod wal;

pub type Extension = NoOpStrategy;
pub type NS<P> = NodeSegmentView<P>;
pub type ES<P> = EdgeSegmentView<P>;
pub type GS<P> = GraphPropSegmentView<P>;
pub type NTI = <Extension as PersistenceStrategy>::NTI;
pub type Layer<P> = GraphStore<NS<P>, ES<P>, GS<P>, P>;

pub type Wal = <Extension as PersistenceStrategy>::Wal;
pub type ControlFile = <Extension as PersistenceStrategy>::ControlFile;
pub type Config = <Extension as PersistenceStrategy>::Config;
pub type Args = <Config as ConfigOps>::Args;
pub type GIDResolver = MappingResolver;

pub type ReadLockedLayer<P> = ReadLockedGraphStore<NS<P>, ES<P>, GS<P>, P>;
pub type ReadLockedNodes<P> = ReadLockedNodeStorage<NS<P>, P>;
pub type ReadLockedEdges<P> = ReadLockedEdgeStorage<ES<P>, P>;

pub type NodeEntry<'a> = MemNodeEntry<'a, RwLockReadGuard<'a, MemNodeSegment>>;
pub type EdgeEntry<'a> = MemEdgeEntry<'a, RwLockReadGuard<'a, MemEdgeSegment>>;
pub type GraphPropEntry<'a> = MemGraphPropEntry<'a>;
pub type NodeEntryRef<'a> = MemNodeRef<'a>;
pub type EdgeEntryRef<'a> = MemEdgeRef<'a>;
pub type GraphPropEntryRef<'a> = MemGraphPropRef<'a>;
pub type NodeTypeEntry = MemNodeTypeEntry;

pub type NodePropAdditions<'a> = GenericTimeOps<'a, PropAdditionCellsRef<'a, MemNodeRef<'a>>>;
pub type NodeEdgeAdditions<'a> = GenericTimeOps<'a, EdgeAdditionCellsRef<'a, MemNodeRef<'a>>>;

pub type EdgeAdditions<'a> = GenericTimeOps<'a, AdditionCellsRef<'a, MemEdgeRef<'a>>>;
pub type EdgeDeletions<'a> = GenericTimeOps<'a, DeletionCellsRef<'a, MemEdgeRef<'a>>>;

pub type NodeTProps<'a> = GenericTProps<'a, MemNodeRef<'a>>;
pub type EdgeTProps<'a> = GenericTProps<'a, MemEdgeRef<'a>>;
pub type GraphTProps<'a> = GenericTProps<'a, MemGraphPropRef<'a>>;

pub mod error {
    use std::{io, panic::Location, path::PathBuf, sync::Arc};

    use crate::resolver::mapping_resolver::InvalidNodeId;
    use raphtory_api::core::{
        entities::properties::prop::{PropError, PropTypeError},
        storage::graph_folder::GraphFolderError,
        utils::time::ParseTimeError,
    };
    use raphtory_core::entities::properties::props::MetadataError;

    #[derive(thiserror::Error, Debug)]
    pub enum StorageError {
        #[error("External Storage Error {0}")]
        External(#[from] Arc<dyn std::error::Error + Send + Sync>),
        #[error("{source} at {location}")]
        IO {
            source: io::Error,
            location: &'static Location<'static>,
        },
        #[error("Serde error: {0}")]
        Serde(#[from] serde_json::Error),
        #[error("Arrow-rs error: {0}")]
        ArrowRS(#[from] arrow_schema::ArrowError),
        #[error("Parquet error: {0}")]
        Parquet(#[from] parquet::errors::ParquetError),
        #[error(transparent)]
        PropError(#[from] PropError),
        #[error(transparent)]
        PropTypeError(#[from] PropTypeError),
        #[error(transparent)]
        MetadataError(#[from] MetadataError),
        #[error("Empty Graph: {0}")]
        EmptyGraphDir(PathBuf),
        #[error("Failed to parse time string")]
        ParseTime {
            #[from]
            source: ParseTimeError,
        },
        // #[error("Failed to mutate: {0}")]
        // MutationError(#[from] MutationError),
        #[error("Unnamed Failure: {0}")]
        GenericFailure(String),
        #[error(transparent)]
        GraphFolder(#[from] GraphFolderError),
        #[error(transparent)]
        InvalidNodeId(#[from] InvalidNodeId),

        #[error("Failed to vacuum storage")]
        VacuumError,

        #[error("Read only graph")]
        ReadOnlyGraphError,

        #[error("Disk storage not supported")]
        DiskStorageNotSupported,

        #[error("Graph requires WAL recovery; load with WAL enabled")]
        RecoveryRequired,

        #[error("Graph is locked by a bulk load or stage; retry once it finishes")]
        BulkLoadInProgress,

        #[error("Graph has been replaced by a newer version; retry on the current graph")]
        Outdated,

        #[error("Invalid event id file")]
        InvalidEventId,
    }

    impl StorageError {
        /// Propagate external errors from other crates through StorageError.
        pub fn from_external<E: std::error::Error + Send + Sync + 'static>(error: E) -> Self {
            Self::External(Arc::new(error))
        }
    }

    impl From<io::Error> for StorageError {
        #[track_caller]
        fn from(source: io::Error) -> Self {
            let location = Location::caller();
            StorageError::IO { source, location }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
#[repr(transparent)]
pub struct LocalPOS(pub u32);

impl From<usize> for LocalPOS {
    fn from(value: usize) -> Self {
        assert!(value <= u32::MAX as usize);
        LocalPOS(value as u32)
    }
}

impl From<LocalPOS> for usize {
    fn from(id: LocalPOS) -> Self {
        id.0 as usize
    }
}

impl LocalPOS {
    pub fn as_vid(self, segment_id: usize, max_page_len: u32) -> VID {
        VID(segment_id * (max_page_len as usize) + (self.0 as usize))
    }

    pub fn as_eid(self, segment_id: usize, max_page_len: u32) -> EID {
        EID(segment_id * (max_page_len as usize) + (self.0 as usize))
    }

    pub fn as_index(self) -> usize {
        self.0 as usize
    }
}

pub fn calculate_size_recursive(path: &Path) -> Result<usize, std::io::Error> {
    let mut size = 0;
    if path.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                size += calculate_size_recursive(&path)?;
            } else {
                size += path.metadata()?.len() as usize;
            }
        }
    } else {
        size += path.metadata()?.len() as usize;
    }
    Ok(size)
}

pub fn collect_tree_paths(path: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if path.is_dir() {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let entry_path = entry.path();
            if entry_path.is_dir() {
                paths.extend(collect_tree_paths(&entry_path));
            } else {
                paths.push(entry_path);
            }
        }
    } else {
        paths.push(path.to_path_buf());
    }
    paths
}

/// Read guard for a scan entering a segment: a writer waiting on it gets up to 1 ms to go first.
/// The wait is bounded, so a thread already reading the segment cannot deadlock on it.
pub fn read_arc_after_writer<A>(l: &Arc<RwLock<A>>) -> ArcRwLockReadGuard<A> {
    if l.is_locked_exclusive() {
        let until = Instant::now() + Duration::from_millis(1);
        while l.is_locked_exclusive() && Instant::now() < until {
            thread::yield_now();
        }
    }
    l.read_arc_recursive()
}

pub fn loop_lock_write<A>(l: &RwLock<A>) -> RwLockWriteGuard<'_, A> {
    const MAX_BACKOFF_US: u64 = 1000; // 1ms max
    let mut backoff_us = 1;

    loop {
        if let Some(guard) = l.try_write_for(Duration::from_micros(50)) {
            return guard;
        }

        thread::park_timeout(Duration::from_micros(backoff_us));
        backoff_us = (backoff_us * 2).min(MAX_BACKOFF_US);
    }
}

pub fn loop_lock_write_arc<A>(l: &Arc<RwLock<A>>) -> ArcRwLockWriteGuard<A> {
    const MAX_BACKOFF_US: u64 = 1000; // 1ms max
    let mut backoff_us = 1;

    loop {
        if let Some(guard) = l.try_write_arc_for(Duration::from_micros(50)) {
            return guard;
        }

        thread::park_timeout(Duration::from_micros(backoff_us));
        backoff_us = (backoff_us * 2).min(MAX_BACKOFF_US);
    }
}

/// In-memory shim that mirrors the disk-storage function of the same name.
/// In-memory graphs have no on-disk `graph_props` segment to read from, so
/// callers always get an empty result. The existence of this symbol
/// preserves the drop-in compatibility between this crate and
/// `db4-disk-storage` when used as the workspace `storage` alias.
pub fn read_constant_graph_properties(
    _graph_dir: impl AsRef<Path>,
) -> Result<
    Vec<(
        raphtory_api::core::storage::arc_str::ArcStr,
        raphtory_api::core::entities::properties::prop::Prop,
    )>,
    error::StorageError,
> {
    Ok(Vec::new())
}
