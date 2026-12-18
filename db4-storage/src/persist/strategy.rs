use crate::{
    api::{
        edges::EdgeSegmentOps,
        graph_props::GraphPropSegmentOps,
        node_type_index::NodeTypeIndexOps,
        nodes::{
            GlobalPropCandidates, NodeSegmentOps, PropPredicate, PropSemantics, SelectedProps,
        },
    },
    error::StorageError,
    persist::{
        config::{BaseConfig, ConfigOps},
        control_file::{ControlFileOps, NoControlFile},
    },
    segments::{
        edge::segment::{EdgeSegmentView, MemEdgeSegment},
        graph_prop::{GraphPropSegmentView, segment::MemGraphPropSegment},
        node::segment::{MemNodeSegment, NodeSegmentView},
        node_type_index::{MemNodeTypeIndex, NodeTypeIndexView},
    },
    wal::{GraphWalOps, WalOps, no_wal::NoWal},
};
use std::{
    fmt::Debug,
    ops::DerefMut,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

pub trait PersistenceStrategy: Debug + Clone + Send + Sync + 'static {
    type NS: NodeSegmentOps;
    type ES: EdgeSegmentOps;
    type GS: GraphPropSegmentOps;
    type NTI: NodeTypeIndexOps<Extension = Self>;
    type Wal: WalOps + GraphWalOps;
    type Config: ConfigOps;
    type ControlFile: ControlFileOps;

    fn new(graph_dir: Option<&Path>, config: Self::Config) -> Result<Self, StorageError>;

    fn load(graph_dir: &Path, config: Self::Config) -> Result<Self, StorageError>;

    fn config(&self) -> &Self::Config;

    fn config_mut(&mut self) -> &mut Self::Config;

    fn wal(&self) -> &Self::Wal;

    fn control_file(&self) -> &Self::ControlFile;

    fn copy_to(&self, src: &Path, dst: &Path) -> Result<(), StorageError>;

    /// Called after every write and checks memory limits to decide if a flush is needed.
    /// An error is a flush that ran inline and failed; the write itself is in memory.
    fn persist_node_segment(
        &self,
        head: impl DerefMut<Target = MemNodeSegment>,
        segment: &Self::NS,
    ) -> Result<(), StorageError>
    where
        Self: Sized;

    /// Called after every write and checks memory limits to decide if a flush is needed
    fn persist_edge_segment(
        &self,
        head: impl DerefMut<Target = MemEdgeSegment>,
        segment: &Self::ES,
    ) -> Result<(), StorageError>
    where
        Self: Sized;

    fn persist_graph_prop_segment(
        &self,
        head: impl DerefMut<Target = MemGraphPropSegment>,
        segment: &Self::GS,
    ) -> Result<(), StorageError>
    where
        Self: Sized;

    fn persist_node_type_index(
        &self,
        head: Option<impl DerefMut<Target = MemNodeTypeIndex>>,
        index: &Self::NTI,
    ) where
        Self: Sized;

    /// Indicates whether the strategy persists to disk or not.
    fn disk_storage_enabled() -> bool;

    /// Counter for tracking the memory usage of the graph.
    fn memory_tracker(&self) -> &Arc<AtomicUsize>;

    /// Counter for the event id.
    fn event_id(&self) -> &AtomicUsize;

    fn read_event_id(&self) -> usize {
        self.event_id().load(Ordering::Relaxed)
    }

    fn set_event_id(&self, event_id: usize) {
        self.event_id().store(event_id, Ordering::Relaxed);
    }

    fn next_event_id(&self) -> usize {
        self.event_id().fetch_add(1, Ordering::Relaxed)
    }

    fn reserve_event_ids(&self, num_ids: usize) -> usize {
        self.event_id().fetch_add(num_ids, Ordering::Relaxed)
    }

    fn set_max_event_id(&self, value: usize) {
        self.event_id()
            .fetch_max(value.saturating_add(1), Ordering::Relaxed);
    }

    /// The current memory usage of the graph in bytes.
    fn memory_usage(&self) -> usize {
        self.memory_tracker().load(Ordering::Relaxed)
    }

    /// Called by bulk loaders to decide if a global flush should be triggered
    fn should_flush(&self) -> bool;

    fn should_pause(&self) -> bool;

    /// Resolve a node property predicate to a global candidate superset using
    /// property indexes, if this strategy maintains them. `metadata` selects
    /// the metadata prop-id space over the temporal one; `max_segment_len` is
    /// the VID stride. `None` means the predicate cannot be served and the
    /// caller should scan as usual. Candidates may include non-matching nodes
    /// — callers must verify every candidate.
    fn node_prop_candidates(
        &self,
        _max_candidate_size: usize,
        _prop_id: usize,
        _metadata: bool,
        _predicate: &PropPredicate,
        _semantics: PropSemantics,
    ) -> Option<GlobalPropCandidates> {
        None
    }

    /// Window answers come from the segments' time indexes; `false` leaves windows to the
    /// scan. Strategies without a time index never answer.
    fn time_index_reads(&self) -> bool {
        false
    }

    /// Rebuild the property indexes over `selected`. A no-op for
    /// strategies without index support.
    fn build_node_prop_index<'a>(
        &self,
        _segments: impl Iterator<Item = &'a Self::NS> + Send,
        _max_segment_len: u32,
        _selected: &SelectedProps,
    ) -> Result<(), StorageError>
    where
        Self: Sized,
        Self::NS: 'a,
    {
        Ok(())
    }

    /// Replace the persisted selection: the node property names index builds
    /// consider (`None` = every indexable property), and whether the node id
    /// (GID) column is indexed. Takes effect at the next build, and survives
    /// reopening the graph.
    fn set_indexed_node_props(
        &self,
        _names: Option<Vec<String>>,
        _index_gid: bool,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    /// The persisted set of node property names index builds consider, or
    /// `None` when every indexable property is considered.
    fn indexed_node_props(&self) -> Option<Vec<String>> {
        None
    }

    /// Whether the persisted selection includes the node id (GID) column.
    fn indexed_gid(&self) -> bool {
        false
    }

    /// Whether the index is built and not stale
    fn index_serves(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone)]
pub struct NoOpStrategy {
    config: BaseConfig,
    memory_tracker: Arc<AtomicUsize>,
    event_id: Arc<AtomicUsize>,
    wal: NoWal,
    control_file: NoControlFile,
}

impl PersistenceStrategy for NoOpStrategy {
    type NS = NodeSegmentView<Self>;
    type ES = EdgeSegmentView<Self>;
    type GS = GraphPropSegmentView<Self>;
    type NTI = NodeTypeIndexView<Self>;
    type Wal = NoWal;
    type Config = BaseConfig;
    type ControlFile = NoControlFile;

    fn new(_graph_dir: Option<&Path>, config: BaseConfig) -> Result<Self, StorageError> {
        Ok(Self {
            config,
            wal: NoWal,
            control_file: NoControlFile,
            memory_tracker: Arc::new(AtomicUsize::new(0)),
            event_id: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn load(_graph_dir: &Path, _config: Self::Config) -> Result<Self, StorageError> {
        Err(StorageError::DiskStorageNotSupported)
    }

    fn config(&self) -> &Self::Config {
        &self.config
    }

    fn config_mut(&mut self) -> &mut Self::Config {
        &mut self.config
    }

    fn wal(&self) -> &Self::Wal {
        &self.wal
    }

    fn control_file(&self) -> &Self::ControlFile {
        &self.control_file
    }

    fn copy_to(&self, _src: &Path, _dst: &Path) -> Result<(), StorageError> {
        Ok(())
    }

    fn persist_node_segment(
        &self,
        _head: impl DerefMut<Target = MemNodeSegment>,
        _segment: &Self::NS,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn persist_edge_segment(
        &self,
        _head: impl DerefMut<Target = MemEdgeSegment>,
        _segment: &Self::ES,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn persist_graph_prop_segment(
        &self,
        _head: impl DerefMut<Target = MemGraphPropSegment>,
        _segment: &Self::GS,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn persist_node_type_index(
        &self,
        _head: Option<impl DerefMut<Target = MemNodeTypeIndex>>,
        _index: &Self::NTI,
    ) {
        // No operation
    }

    fn disk_storage_enabled() -> bool {
        false
    }

    fn memory_tracker(&self) -> &Arc<AtomicUsize> {
        &self.memory_tracker
    }

    fn event_id(&self) -> &AtomicUsize {
        &self.event_id
    }

    fn should_flush(&self) -> bool {
        false
    }

    fn should_pause(&self) -> bool {
        false
    }

    /// Window answers come from the segments' time indexes; `false` leaves windows to the
    /// scan. Strategies without a time index never answer.
    /// This is used for benchmarks and tests to check indexes match the scan results.
    /// It is not used in production, where the time index is always used.
    fn time_index_reads(&self) -> bool {
        true
    }
}
