use super::{
    edges::{edge_entry::EdgeStorageEntry, unlocked::UnlockedEdges},
    nodes::node_entry::NodeStorageEntry,
};
use crate::graph::{
    edges::edges::{EdgesStorage, EdgesStorageRef},
    locked::ReadLockedGraph,
    nodes::{nodes::NodesStorage, nodes_ref::NodesStorageEntry},
};
use db4_graph::TemporalGraph;
use itertools::Either;
use raphtory_api::core::{
    entities::{
        edges::edge_ref::Dir,
        properties::meta::{LayerPresenceRef, Meta},
        LayerId, LayerIds, LayerVariants, EID, VID,
    },
    storage::graph_folder::{
        src_version as graph_src_version, version as graph_version, GraphFolder, GraphFolderError,
        GraphPaths,
    },
};
use raphtory_core::entities::{edges::edge_ref::EdgeRef, nodes::node_ref::NodeRef};
use std::{collections::HashSet, fmt::Debug, iter, sync::Arc};
use storage::{
    api::{
        nodes::{GlobalPropCandidates, PropPredicate, PropSemantics, SelectedProps},
        time_buckets::{BoxedBuckets, TimeOrder, TimeSpan},
        time_index::{TimeWindow, WindowBitmaps},
    },
    error::StorageError,
    pages::SegmentCounts,
    persist::strategy::PersistenceStrategy,
    state::StateIndex,
    utils::Iter2,
    Extension, GraphPropEntry, NTI,
};
use thiserror::Error;

pub use storage::api::nodes::{
    GlobalPropCandidates as NodeGlobalPropCandidates, PropPredicate as NodePropPredicate,
    PropSemantics as NodePropSemantics,
};

#[derive(Clone, Debug)]
pub enum GraphStorage {
    Locked(ReadLockedGraph),
    Unlocked(Arc<TemporalGraph>),
}

#[derive(Error, Debug)]
pub enum Immutable {
    #[error("The graph is locked and cannot be mutated")]
    ReadLockedImmutable,
}

impl From<Arc<TemporalGraph>> for GraphStorage {
    fn from(value: Arc<TemporalGraph>) -> Self {
        Self::Unlocked(value)
    }
}

impl From<TemporalGraph> for GraphStorage {
    fn from(value: TemporalGraph) -> Self {
        Self::Unlocked(Arc::new(value))
    }
}

impl std::fmt::Display for GraphStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Graph(num_nodes={}, num_edges={})",
            self.unfiltered_num_nodes(&LayerIds::All),
            self.unfiltered_num_edges(&LayerIds::All),
        )
    }
}

impl GraphStorage {
    /// Check if two storage instances point at the same underlying storage
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match self {
            GraphStorage::Locked(this_graph) => {
                let graph = this_graph.graph();

                match other {
                    GraphStorage::Locked(other) => Arc::ptr_eq(graph, other.graph()),
                    GraphStorage::Unlocked(other_graph) => Arc::ptr_eq(graph, other_graph),
                }
            }
            GraphStorage::Unlocked(this_graph) => match other {
                GraphStorage::Locked(other) => Arc::ptr_eq(this_graph, other.graph()),
                GraphStorage::Unlocked(other_graph) => Arc::ptr_eq(this_graph, other_graph),
            },
        }
    }

    #[inline(always)]
    pub fn is_immutable(&self) -> bool {
        match self {
            GraphStorage::Locked(_) => true,
            GraphStorage::Unlocked(_) => false,
        }
    }

    #[inline(always)]
    pub fn lock(&self) -> Self {
        match self {
            GraphStorage::Unlocked(storage) => {
                let locked = ReadLockedGraph::new(storage.clone());
                GraphStorage::Locked(locked)
            }
            _ => self.clone(),
        }
    }

    pub fn flush(&self) -> Result<(), StorageError> {
        match self {
            GraphStorage::Locked(_) => Err(StorageError::ReadOnlyGraphError),
            GraphStorage::Unlocked(graph) => graph.flush(),
        }
    }

    pub fn vacuum(&self) -> Result<(), StorageError> {
        match self {
            GraphStorage::Locked(_) => Err(StorageError::ReadOnlyGraphError),
            GraphStorage::Unlocked(graph) => graph.vacuum(),
        }
    }

    #[inline(always)]
    pub fn nodes(&self) -> NodesStorageEntry<'_> {
        match self {
            GraphStorage::Locked(storage) => NodesStorageEntry::Mem(storage.nodes().as_ref()),
            GraphStorage::Unlocked(storage) => {
                NodesStorageEntry::Unlocked(storage.storage().nodes().locked())
            }
        }
    }

    /// Node ids per node segment: the stride of node id sets.
    pub fn node_stride(&self) -> usize {
        self.temporal_graph().storage().nodes().max_segment_len() as usize
    }

    /// Edge ids per edge segment: the stride of edge id sets.
    pub fn edge_stride(&self) -> usize {
        self.temporal_graph().storage().edges().max_page_len() as usize
    }

    pub fn num_node_segments(&self) -> usize {
        match self {
            GraphStorage::Locked(storage) => storage.graph().storage().nodes().num_segments(),
            GraphStorage::Unlocked(storage) => storage.storage().nodes().num_segments(),
        }
    }

    pub fn node_type_index(&self) -> &Arc<NTI> {
        match self {
            GraphStorage::Locked(storage) => storage.graph().storage().nodes().node_type_index(),
            GraphStorage::Unlocked(storage) => storage.storage().nodes().node_type_index(),
        }
    }

    pub fn num_edge_segments(&self) -> usize {
        match self {
            GraphStorage::Locked(storage) => storage.graph().storage().edges().num_segments(),
            GraphStorage::Unlocked(storage) => storage.storage().edges().num_segments(),
        }
    }

    fn temporal_graph(&self) -> &TemporalGraph {
        match self {
            GraphStorage::Locked(storage) => storage.graph(),
            GraphStorage::Unlocked(storage) => storage,
        }
    }

    /// Resolve a node property predicate to a candidate VID superset using the
    /// storage backend's property indexes, if it has them for this property.
    /// `metadata` selects the metadata prop-id space over the temporal one.
    /// `None` means the predicate cannot be served and callers should scan.
    /// Candidates may include non-matching nodes — callers must still verify.
    pub fn node_prop_candidates(
        &self,
        prop_id: usize,
        metadata: bool,
        predicate: &PropPredicate,
        semantics: PropSemantics,
    ) -> Option<GlobalPropCandidates> {
        let storage = self.temporal_graph().storage();
        let nodes = storage.nodes();

        let max_candidate_size = nodes.num_nodes() / 4;
        storage.extension().node_prop_candidates(
            max_candidate_size,
            prop_id,
            metadata,
            predicate,
            semantics,
        )
    }

    /// Whether the time index answers windows over `layers`; when not, the scan does.
    fn time_index_answers(&self, layers: &LayerIds) -> bool {
        // no layers: the scan answers
        !layers.is_none()
            && self
                .temporal_graph()
                .storage()
                .extension()
                .time_index_reads()
    }

    /// [`Self::window_nodes`] on the calling thread, one segment after another, with no rayon
    /// job: safe to call from inside a rayon job without the worker taking on other work while
    /// it waits.
    pub fn window_nodes_seq(
        &self,
        window: &TimeWindow,
        layers: &LayerIds,
    ) -> Option<WindowBitmaps> {
        if !self.time_index_answers(layers) {
            return None;
        }
        let layers = || self.layer_ids_iter(layers);
        Some(match self {
            GraphStorage::Locked(storage) => storage.nodes().window_rows_seq(window, layers),
            // one segment locked at a time, as `window_nodes` does
            GraphStorage::Unlocked(storage) => {
                storage.storage().nodes().window_rows_seq(window, layers)
            }
        })
    }

    /// The node rows over `layers` in `span`, as bucket sources in `order`, each with the id
    /// of its segment's first node; `None` means scan (index reads off, no layers, or a part
    /// without a time index). No segment stays locked between calls on a source.
    pub fn node_buckets(
        &self,
        span: TimeSpan,
        layers: &LayerIds,
        order: TimeOrder,
    ) -> Option<Vec<(usize, BoxedBuckets<'_>)>> {
        if !self.time_index_answers(layers) {
            return None;
        }
        let layers = || self.layer_ids_iter(layers);
        match self {
            // the snapshot this graph already holds
            GraphStorage::Locked(storage) => storage.nodes().node_buckets(span, layers, order),
            GraphStorage::Unlocked(storage) => {
                let sources = storage.storage().nodes().node_buckets(span, layers, order)?;
                Some(
                    sources
                        .into_iter()
                        .map(|(offset, source)| (offset, source as BoxedBuckets<'_>))
                        .collect(),
                )
            }
        }
    }

    /// The nodes in `window` over `layers`, answered by each segment; `None` means scan.
    pub fn window_nodes(&self, window: &TimeWindow, layers: &LayerIds) -> Option<WindowBitmaps> {
        if !self.time_index_answers(layers) {
            return None;
        }
        let layers = || self.layer_ids_iter(layers);
        Some(match self {
            // the snapshot this graph already holds
            GraphStorage::Locked(storage) => storage.nodes().window_rows(window, layers),
            // one segment locked at a time: holding them all would wait on a writer that
            // holds one segment while it waits for another
            GraphStorage::Unlocked(storage) => {
                storage.storage().nodes().window_rows(window, layers)
            }
        })
    }

    /// The edges in `window` over `layers`, answered by each segment; `None` means scan.
    pub fn window_edges(&self, window: &TimeWindow, layers: &LayerIds) -> Option<WindowBitmaps> {
        // no layers: the scan answers
        if layers.is_none() {
            return None;
        }
        if !self
            .temporal_graph()
            .storage()
            .extension()
            .time_index_reads()
        {
            return None;
        }
        Some(
            self.edges()
                .window_rows(window, || self.layer_ids_iter(layers)),
        )
    }

    /// Rebuild the node property indexes. A no-op for backends
    /// without index support.
    ///
    /// `props` replaces the persisted selection of property names before
    /// building; pass `None` to build with whatever selection is already
    /// stored. A graph that has never had one indexes every indexable
    /// property. Properties left out are not indexed, and filters over them
    /// fall back to a scan.
    ///
    /// `index_gid` covers the node's external id, which is stored as a
    /// metadata property with no user-facing name and so cannot be selected
    /// through `props`. It always takes effect and is always persisted, so a
    /// later `build_node_prop_index(None, ..)` keeps whatever was last asked
    /// for.
    ///
    /// Names are resolved to prop ids here, per build: a name no property has
    /// yet selects nothing now, and starts selecting the column as soon as
    /// something creates it.
    pub fn build_node_prop_index(
        &self,
        props: Option<Vec<String>>,
        index_gid: bool,
    ) -> Result<(), StorageError> {
        let storage = self.temporal_graph().storage();
        // `None` keeps the stored names; the flag is explicit every time
        let names = props.or_else(|| storage.extension().indexed_node_props());
        storage
            .extension()
            .set_indexed_node_props(names.clone(), index_gid)?;

        let nodes = storage.nodes();
        let selected = match names {
            None => SelectedProps::all(index_gid),
            Some(names) => {
                let meta = nodes.prop_meta();
                let mut temporal = HashSet::new();
                let mut metadata = HashSet::new();
                for name in &names {
                    if let Some(id) = meta.get_prop_id(name, false) {
                        temporal.insert(id);
                    }
                    if let Some(id) = meta.get_prop_id(name, true) {
                        metadata.insert(id);
                    }
                }
                SelectedProps::only(temporal, metadata, index_gid)
            }
        };
        storage.extension().build_node_prop_index(
            nodes.segments_iter(),
            nodes.max_segment_len(),
            &selected,
        )
    }

    /// Replace the persisted selection without building. `props: None`
    /// restores "every indexable property", which is the only way back once a
    /// selection has been set — an empty list means "index nothing".
    pub fn set_indexed_node_props(
        &self,
        props: Option<Vec<String>>,
        index_gid: bool,
    ) -> Result<(), StorageError> {
        self.temporal_graph()
            .storage()
            .extension()
            .set_indexed_node_props(props, index_gid)
    }

    /// The persisted node property names index builds consider, or `None` when
    /// every indexable property is considered.
    pub fn indexed_node_props(&self) -> Option<Vec<String>> {
        self.temporal_graph()
            .storage()
            .extension()
            .indexed_node_props()
    }

    /// Whether index builds cover the node's external id.
    pub fn indexed_gid(&self) -> bool {
        self.temporal_graph().storage().extension().indexed_gid()
    }

    /// Whether the index is built and up to date
    pub fn index_serves(&self) -> bool {
        self.temporal_graph().storage().extension().index_serves()
    }

    #[inline(always)]
    pub fn internalise_node(&self, v: NodeRef) -> Option<VID> {
        match v {
            NodeRef::Internal(vid) => Some(vid),
            node_ref => match self {
                GraphStorage::Locked(locked) => locked.graph().resolve_node_ref(node_ref),
                GraphStorage::Unlocked(unlocked) => unlocked.resolve_node_ref(node_ref),
            },
        }
    }

    #[inline(always)]
    pub fn unfiltered_num_nodes(&self, layer_ids: &LayerIds) -> usize {
        match self {
            GraphStorage::Locked(storage) => storage.graph().internal_num_nodes(layer_ids),
            GraphStorage::Unlocked(storage) => storage.internal_num_nodes(layer_ids),
        }
    }

    #[inline(always)]
    pub fn unfiltered_num_edges(&self, layer_ids: &LayerIds) -> usize {
        match self {
            GraphStorage::Locked(storage) => storage.graph().internal_num_edges(layer_ids),
            GraphStorage::Unlocked(storage) => storage.internal_num_edges(layer_ids),
        }
    }

    #[inline(always)]
    pub fn unfiltered_num_layers(&self) -> usize {
        match self {
            GraphStorage::Locked(storage) => storage.graph().num_layers(),
            GraphStorage::Unlocked(storage) => storage.num_layers(),
        }
    }

    #[inline(always)]
    pub fn core_nodes(&self) -> NodesStorage {
        match self {
            GraphStorage::Locked(storage) => NodesStorage::new(storage.nodes().clone()),
            GraphStorage::Unlocked(storage) => {
                NodesStorage::new(storage.read_locked().nodes.clone())
            }
        }
    }

    #[inline(always)]
    pub fn core_node<'a>(&'a self, vid: VID) -> NodeStorageEntry<'a> {
        match self {
            GraphStorage::Locked(storage) => NodeStorageEntry::Mem(storage.nodes().node_ref(vid)),
            GraphStorage::Unlocked(storage) => {
                NodeStorageEntry::Unlocked(storage.storage().nodes().node(vid))
            }
        }
    }

    /// Try to get a node that may not be initialised yet
    pub fn try_core_node<'a>(&'a self, vid: VID) -> Option<NodeStorageEntry<'a>> {
        match self {
            GraphStorage::Locked(storage) => {
                storage.nodes().try_node_ref(vid).map(NodeStorageEntry::Mem)
            }
            GraphStorage::Unlocked(storage) => storage
                .storage()
                .nodes()
                .try_node(vid)
                .map(NodeStorageEntry::Unlocked),
        }
    }

    #[inline(always)]
    pub fn edges(&self) -> EdgesStorageRef<'_> {
        match self {
            GraphStorage::Locked(storage) => EdgesStorageRef::Mem(storage.edges().as_ref()),
            GraphStorage::Unlocked(storage) => {
                EdgesStorageRef::Unlocked(UnlockedEdges(storage.storage()))
            }
        }
    }

    #[inline(always)]
    pub fn owned_edges(&self) -> EdgesStorage {
        match self {
            GraphStorage::Locked(storage) => EdgesStorage::new(storage.edges().clone()),
            GraphStorage::Unlocked(storage) => {
                EdgesStorage::new(storage.storage().edges().locked().into())
            }
        }
    }

    #[inline(always)]
    pub fn edge_entry(&self, eid: Either<EID, EdgeRef>, dir: Dir) -> EdgeStorageEntry<'_> {
        match self {
            GraphStorage::Locked(storage) => {
                EdgeStorageEntry::Mem(storage.edges().edge_ref(eid, dir))
            }
            GraphStorage::Unlocked(storage) => {
                EdgeStorageEntry::Unlocked(storage.storage().edges().edge(eid, dir))
            }
        }
    }

    /// Acquired a locked, read-only view of graph properties / metadata.
    #[inline(always)]
    pub fn graph_entry(&self) -> GraphPropEntry<'_> {
        match self {
            GraphStorage::Locked(storage) => storage.graph().storage().graph_props().graph_entry(),
            GraphStorage::Unlocked(storage) => storage.storage().graph_props().graph_entry(),
        }
    }

    pub fn layer_ids_iter(&self, layer_ids: &LayerIds) -> impl Iterator<Item = LayerId> {
        match layer_ids {
            LayerIds::None => LayerVariants::None(iter::empty()),
            LayerIds::All => LayerVariants::All((1..=self.unfiltered_num_layers()).map(LayerId)),
            LayerIds::One(id) => LayerVariants::One(iter::once(*id)),
            LayerIds::Multiple(ids) => LayerVariants::Multiple(ids.clone().into_iter()),
        }
    }

    pub fn node_meta(&self) -> &Meta {
        match self {
            GraphStorage::Locked(storage) => storage.graph().node_meta(),
            GraphStorage::Unlocked(storage) => storage.node_meta(),
        }
    }

    pub fn edge_meta(&self) -> &Meta {
        match self {
            GraphStorage::Locked(storage) => storage.graph().edge_meta(),
            GraphStorage::Unlocked(storage) => storage.edge_meta(),
        }
    }

    pub fn graph_props_meta(&self) -> &Meta {
        match self {
            GraphStorage::Locked(storage) => storage.graph().graph_props_meta(),
            GraphStorage::Unlocked(storage) => storage.graph_props_meta(),
        }
    }

    /// The graph's per-layer property presence bitset, may be locked or unlocked.
    pub fn node_temporal_presence(&self) -> LayerPresenceRef<'_> {
        match self {
            GraphStorage::Locked(storage) => {
                LayerPresenceRef::Locked(&storage.node_presence().temporal)
            }
            GraphStorage::Unlocked(storage) => {
                LayerPresenceRef::Live(storage.node_meta().temporal_prop_mapper())
            }
        }
    }

    /// The graph's per-layer metadata presence bitset, may be locked or unlocked.
    pub fn node_metadata_presence(&self) -> LayerPresenceRef<'_> {
        match self {
            GraphStorage::Locked(storage) => {
                LayerPresenceRef::Locked(&storage.node_presence().metadata)
            }
            GraphStorage::Unlocked(storage) => {
                LayerPresenceRef::Live(storage.node_meta().metadata_mapper())
            }
        }
    }

    /// The graph's per-layer property presence bitset, may be locked or unlocked.
    pub fn edge_temporal_presence(&self) -> LayerPresenceRef<'_> {
        match self {
            GraphStorage::Locked(storage) => {
                LayerPresenceRef::Locked(&storage.edge_presence().temporal)
            }
            GraphStorage::Unlocked(storage) => {
                LayerPresenceRef::Live(storage.edge_meta().temporal_prop_mapper())
            }
        }
    }

    /// The graph's per-layer metadata presence bitset, may be locked or unlocked.
    pub fn edge_metadata_presence(&self) -> LayerPresenceRef<'_> {
        match self {
            GraphStorage::Locked(storage) => {
                LayerPresenceRef::Locked(&storage.edge_presence().metadata)
            }
            GraphStorage::Unlocked(storage) => {
                LayerPresenceRef::Live(storage.edge_meta().metadata_mapper())
            }
        }
    }

    pub fn extension(&self) -> &Extension {
        match self {
            GraphStorage::Locked(storage) => storage.graph().extension(),
            GraphStorage::Unlocked(storage) => storage.extension(),
        }
    }

    pub fn node_segment_counts(&self) -> SegmentCounts<VID> {
        match self {
            GraphStorage::Locked(storage) => storage.nodes().segment_counts(),
            GraphStorage::Unlocked(storage) => storage.storage().node_segment_counts(),
        }
    }

    pub fn node_entries(&self) -> impl Iterator<Item = NodeStorageEntry<'_>> {
        match self {
            GraphStorage::Locked(storage) => Iter2::I1(
                storage
                    .nodes()
                    .segment_counts()
                    .into_iter()
                    .map(|vid| NodeStorageEntry::Mem(storage.nodes().node_ref(vid))),
            ),
            GraphStorage::Unlocked(storage) => Iter2::I2(
                storage
                    .storage()
                    .nodes()
                    .node_entries()
                    .map(NodeStorageEntry::Segment),
            ),
        }
    }

    pub fn node_state_index(&self) -> StateIndex<VID> {
        self.node_segment_counts().into()
    }

    pub fn edge_segment_counts(&self) -> SegmentCounts<EID> {
        match self {
            GraphStorage::Locked(storage) => storage.edges().segment_counts(),
            GraphStorage::Unlocked(storage) => storage.storage().edge_segment_counts(),
        }
    }
}

impl GraphStorage {
    /// The currently loaded version of this graph.
    pub fn version(&self) -> Result<u32, StorageError> {
        let graph_path = self.graph_path()?;
        Ok(graph_version(&graph_path)?)
    }

    /// The source version this graph was created from.
    pub fn src_version(&self) -> Result<Option<u32>, StorageError> {
        let graph_path = self.graph_path()?;
        Ok(graph_src_version(&graph_path)?)
    }

    /// The active version selected for this graph.
    pub fn active_version(&self) -> Result<u32, StorageError> {
        let folder = GraphFolder::from_graph_path(self.graph_path()?)?;
        Ok(folder.active_version()?)
    }

    /// All versions available for this graph.
    pub fn all_versions(&self) -> Result<Vec<u32>, StorageError> {
        let folder = GraphFolder::from_graph_path(self.graph_path()?)?;
        Ok(folder.all_versions()?)
    }

    /// Set the active version of this graph to `version`.
    pub fn set_active_version(&self, version: u32) -> Result<(), StorageError> {
        let folder = GraphFolder::from_graph_path(self.graph_path()?)?;
        folder.set_active_version(version)?;
        Ok(())
    }

    /// Path of this storage's `graph{id}` directory.
    fn graph_path(&self) -> Result<String, StorageError> {
        let graph_path = self.temporal_graph().graph_dir().ok_or_else(|| {
            StorageError::GenericFailure("graph directory is missing".to_string())
        })?;

        Ok(graph_path
            .to_str()
            .ok_or_else(|| GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()))?
            .to_owned())
    }
}
