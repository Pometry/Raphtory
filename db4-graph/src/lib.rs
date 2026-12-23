use parking_lot::{lock_api::ArcMutexGuard, Mutex, RawMutex};
use raphtory_api::{
    core::{
        entities::{
            self,
            properties::meta::{Meta, STATIC_GRAPH_LAYER_ID},
            GidType, LayerId, Multiple,
        },
        input::input_node::InputNode,
        storage::timeindex::TimeIndexOps,
    },
    ArcRwLockWriteGuard,
};
use raphtory_core::{
    entities::{graph::tgraph::InvalidLayer, nodes::node_ref::NodeRef, GidRef, LayerIds, EID, VID},
    storage::timeindex::EventTime,
};
use rayon::prelude::*;
use std::{ops::Deref, path::Path, sync::Arc};
use storage::{
    api::{
        edges::EdgeSegmentOps,
        graph_props::GraphPropSegmentOps,
        node_type_index::NodeTypeIndexOps,
        nodes::{LockedNSSegment, NodeRefOps, NodeSegmentOps},
    },
    dir::GraphDir,
    error::StorageError,
    pages::{
        layer_counter::GraphStats,
        locked::{
            edges::{LockedEdgeSegment, WriteLockedEdgeSegments},
            graph_props::WriteLockedGraphPropSegment,
            node_type_index::WriteLockedNodeTypeIndex,
            nodes::{WriteLockedNodeSegment, WriteLockedNodeSegments},
        },
        GraphState,
    },
    persist::{control_file::ControlFileOps, strategy::PersistenceStrategy},
    resolver::GIDResolverOps,
    segments::{edge::segment::MemEdgeSegment, node::segment::MemNodeSegment},
    transaction::TransactionManager,
    wal::{GraphWalOps, WalOps},
    Extension, GIDResolver, Layer, LocalPOS, ReadLockedLayer, ES, GS, NS,
};

mod replay;

#[derive(Debug)]
pub struct TemporalGraph<EXT = Extension>
where
    EXT: PersistenceStrategy<NS = NS<EXT>, ES = ES<EXT>, GS = GS<EXT>>,
    NS<EXT>: NodeSegmentOps<Extension = EXT>,
    ES<EXT>: EdgeSegmentOps<Extension = EXT>,
    GS<EXT>: GraphPropSegmentOps<Extension = EXT>,
{
    // TODO: Move resolver inside storage?
    /// Stores mapping between logical to physical node IDs.
    pub gid_resolver: Arc<GIDResolver>,
    storage: Arc<Layer<EXT>>,
    graph_dir: Option<GraphDir>,
    pub transaction_manager: Arc<TransactionManager>,
    /// Exclusive lock held while this graph is being staged for writes.
    stage_lock: Arc<Mutex<()>>,
}

impl<EXT> TemporalGraph<EXT>
where
    EXT: PersistenceStrategy<NS = NS<EXT>, ES = ES<EXT>, GS = GS<EXT>>,
    NS<EXT>: NodeSegmentOps<Extension = EXT>,
    ES<EXT>: EdgeSegmentOps<Extension = EXT>,
    GS<EXT>: GraphPropSegmentOps<Extension = EXT>,
{
    pub fn new(ext: EXT) -> Result<Self, StorageError> {
        let node_meta = Meta::new_for_nodes();
        let edge_meta = Meta::new_for_edges();
        let graph_props_meta = Meta::new_for_graph_props();

        Self::new_with_meta(None, node_meta, edge_meta, graph_props_meta, ext)
    }

    pub fn new_at_path_with_ext(path: impl AsRef<Path>, ext: EXT) -> Result<Self, StorageError> {
        let node_meta = Meta::new_for_nodes();
        let edge_meta = Meta::new_for_edges();
        let graph_props_meta = Meta::new_for_graph_props();

        Self::new_with_meta(
            Some(path.as_ref()),
            node_meta,
            edge_meta,
            graph_props_meta,
            ext,
        )
    }

    pub fn new_with_meta(
        graph_dir: Option<&Path>,
        node_meta: Meta,
        edge_meta: Meta,
        graph_meta: Meta,
        ext: EXT,
    ) -> Result<Self, StorageError> {
        let mut graph_dir = graph_dir.map(GraphDir::from);

        // Ignore graph_dir so in-memory graphs avoid creating files on disk.
        if !Extension::disk_storage_enabled() {
            graph_dir = None;
        }

        if let Some(dir) = graph_dir.as_ref() {
            std::fs::create_dir_all(dir)?
        }

        let id_type = node_meta
            .metadata_mapper()
            .d_types()
            .first()
            .and_then(GidType::from_prop_type);

        let gid_resolver_dir = graph_dir.as_ref().map(|dir| dir.gid_resolver());
        let gid_resolver = match gid_resolver_dir {
            Some(gid_resolver_dir) => GIDResolver::new_with_path(gid_resolver_dir, id_type)?,
            None => GIDResolver::new()?,
        }
        .into();

        let storage: Layer<EXT> =
            Layer::new_with_meta(graph_dir.clone(), node_meta, edge_meta, graph_meta, ext)?;

        Ok(Self {
            graph_dir,
            gid_resolver,
            storage: Arc::new(storage),
            transaction_manager: Arc::new(TransactionManager::new()),
            stage_lock: Arc::new(Mutex::new(())),
        })
    }

    pub fn load(path: impl AsRef<Path>, ext: EXT) -> Result<Self, StorageError> {
        Self::load_inner(path, ext, false)
    }

    /// Load a graph as a read-only snapshot. Multiple read-only handles can
    /// attach to the same graph directory concurrently and writes on the
    /// returned instance are rejected.
    ///
    /// The caller is responsible for skipping crash recovery — see
    /// `Storage::load_read_only`.
    pub fn load_read_only(path: impl AsRef<Path>, ext: EXT) -> Result<Self, StorageError> {
        Self::load_inner(path, ext, true)
    }

    fn load_inner(path: impl AsRef<Path>, ext: EXT, read_only: bool) -> Result<Self, StorageError> {
        let graph_dir = GraphDir::from(path.as_ref());
        let storage = Layer::load(graph_dir.clone(), ext)?;
        let storage = if read_only {
            storage.into_read_only()
        } else {
            storage
        };
        let id_type = storage.nodes().id_type();

        let gid_resolver_dir = graph_dir.gid_resolver();
        let resolver = if read_only {
            GIDResolver::new_readonly_with_path(&gid_resolver_dir, id_type)?
        } else {
            GIDResolver::new_with_path(&gid_resolver_dir, id_type)?
        };

        Ok(Self {
            graph_dir: Some(graph_dir),
            gid_resolver: resolver.into(),
            storage: Arc::new(storage),
            transaction_manager: Arc::new(TransactionManager::new()),
            stage_lock: Arc::new(Mutex::new(())),
        })
    }

    pub fn is_dirty(&self) -> bool {
        self.storage.is_dirty()
    }

    pub fn flush(&self) -> Result<(), StorageError> {
        self.gid_resolver.flush()?;
        self.storage.flush()
    }

    pub fn vacuum(&self) -> Result<(), StorageError> {
        self.storage.vacuum()
    }

    pub fn disk_storage_path(&self) -> Option<&Path> {
        self.graph_dir()
            .filter(|_| Extension::disk_storage_enabled())
    }

    pub fn extension(&self) -> &EXT {
        self.storage().extension()
    }

    pub fn read_event_id(&self) -> usize {
        self.extension().read_event_id()
    }

    pub fn set_event_id(&self, event_id: usize) {
        self.extension().set_event_id(event_id);
    }

    pub fn next_event_id(&self) -> usize {
        self.extension().next_event_id()
    }

    pub fn reserve_event_ids(&self, num_ids: usize) -> usize {
        self.extension().reserve_event_ids(num_ids)
    }

    pub fn set_max_event_id(&self, value: usize) {
        self.extension().set_max_event_id(value);
    }

    pub fn set_max_or_increment_event_id(&self, value: usize) {
        self.next_event_id();
        self.extension().set_max_event_id(value)
    }

    pub fn storage(&self) -> &Arc<Layer<EXT>> {
        &self.storage
    }

    pub fn num_layers(&self) -> usize {
        self.storage.nodes().num_layers() - 1
    }

    #[inline]
    pub fn resolve_node_ref(&self, node: NodeRef) -> Option<VID> {
        let vid = match node {
            NodeRef::Internal(vid) => Some(vid),
            NodeRef::External(GidRef::U64(gid)) => self.gid_resolver.get_u64(gid),
            NodeRef::External(GidRef::Str(string)) => self
                .gid_resolver
                .get_str(string)
                .or_else(|| self.gid_resolver.get_u64(string.id())),
        }?;

        // VIDs in the resolver may not be initialised yet, need to double-check the node actually exists!
        let nodes = self.storage().nodes();
        let (segment_id, pos) = nodes.resolve_pos(vid);
        let node_page = nodes.get_segment(segment_id)?;

        if pos.0 < node_page.num_nodes() {
            Some(vid)
        } else {
            None
        }
    }

    #[inline]
    pub fn internal_num_nodes(&self, layer_ids: &LayerIds) -> usize {
        match layer_ids {
            LayerIds::None => self
                .storage
                .nodes()
                .segments_par_iter()
                .map(|segment| {
                    let locked = segment.locked();
                    locked
                        .iter_entries()
                        .filter(|entry| !entry.node_additions(STATIC_GRAPH_LAYER_ID).is_empty())
                        .count()
                })
                .sum(),
            LayerIds::All => self.storage.nodes().num_nodes(),
            LayerIds::One(id) => self
                .storage
                .nodes()
                .segments_par_iter()
                .map(|segment| {
                    let locked = segment.locked();
                    locked
                        .iter_entries()
                        .filter(|entry| {
                            !entry.node_additions(STATIC_GRAPH_LAYER_ID).is_empty()
                                || entry.has_layer(*id)
                        })
                        .count()
                })
                .sum(),
            LayerIds::Multiple(ids) => {
                // no fast path, need to count
                self.storage
                    .nodes()
                    .segments_par_iter()
                    .map(|segment| {
                        let locked = segment.locked();
                        locked
                            .iter_entries()
                            .filter(|entry| {
                                !entry.node_additions(STATIC_GRAPH_LAYER_ID).is_empty()
                                    || ids.iter().any(|layer| entry.has_layer(layer))
                            })
                            .count()
                    })
                    .sum()
            }
        }
    }

    #[inline]
    pub fn internal_num_edges(&self, layer_ids: &LayerIds) -> usize {
        match layer_ids {
            LayerIds::None => 0,
            LayerIds::All => self.storage.edges().num_edges_layer(STATIC_GRAPH_LAYER_ID),
            LayerIds::One(id) => self.storage.edges().num_edges_layer(*id),
            LayerIds::Multiple(ids) => {
                // no fast path, need to count
                self.storage
                    .edges()
                    .par_iter_segments()
                    .map(|segment| {
                        let head = segment.head();
                        (0..segment.num_edges())
                            .map(LocalPOS)
                            .filter(|pos| {
                                ids.iter()
                                    .any(|layer| segment.has_edge(*pos, layer, head.deref()))
                            })
                            .count()
                    })
                    .sum()
            }
        }
    }

    pub fn read_locked(self: &Arc<Self>) -> ReadLockedLayer<EXT> {
        self.storage.read_locked()
    }

    pub fn edge_meta(&self) -> &Meta {
        self.storage().edge_meta()
    }

    pub fn node_meta(&self) -> &Meta {
        self.storage().node_meta()
    }

    pub fn graph_props_meta(&self) -> &Meta {
        self.storage.graph_props_meta()
    }

    pub fn graph_dir(&self) -> Option<&Path> {
        self.graph_dir.as_ref().map(|p| p.path())
    }

    #[inline]
    pub fn graph_earliest_time(&self) -> Option<i64> {
        Some(self.storage().earliest()).filter(|t| *t != i64::MAX)
    }

    #[inline]
    pub fn graph_latest_time(&self) -> Option<i64> {
        Some(self.storage().latest()).filter(|t| *t != i64::MIN)
    }

    pub fn layer_ids(&self, key: entities::Layer) -> Result<LayerIds, InvalidLayer> {
        match key {
            entities::Layer::None => Ok(LayerIds::None),
            entities::Layer::All => Ok(LayerIds::All),
            entities::Layer::Default => match self.edge_meta().get_default_layer_id() {
                None => Ok(LayerIds::None),
                Some(id) => Ok(LayerIds::One(id)),
            },
            entities::Layer::One(id) => match self.edge_meta().get_layer_id(&id) {
                Some(id) => Ok(LayerIds::One(id)),
                None => Err(InvalidLayer::new(
                    id,
                    Self::get_valid_layers(self.edge_meta()),
                )),
            },
            entities::Layer::Multiple(ids) => {
                let new_layers = ids
                    .iter()
                    .map(|id| {
                        self.edge_meta().get_layer_id(id).ok_or_else(|| {
                            InvalidLayer::new(id.clone(), Self::get_valid_layers(self.edge_meta()))
                        })
                    })
                    .collect::<Result<Vec<_>, InvalidLayer>>()?;
                Ok(self.layer_ids_from_ids(new_layers))
            }
        }
    }

    fn get_valid_layers(edge_meta: &Meta) -> Vec<String> {
        edge_meta
            .layer_meta()
            .keys()
            .iter()
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
    }

    pub fn valid_layer_ids(&self, key: entities::Layer) -> LayerIds {
        match key {
            entities::Layer::None => LayerIds::None,
            entities::Layer::All => LayerIds::All,
            entities::Layer::Default => match self.edge_meta().get_default_layer_id() {
                None => LayerIds::None,
                Some(id) => LayerIds::One(id),
            },
            entities::Layer::One(id) => match self.edge_meta().get_layer_id(&id) {
                Some(id) => LayerIds::One(id),
                None => LayerIds::None,
            },
            entities::Layer::Multiple(ids) => {
                let new_layers = ids
                    .iter()
                    .flat_map(|id| self.edge_meta().get_layer_id(id))
                    .collect::<Vec<_>>();
                self.layer_ids_from_ids(new_layers)
            }
        }
    }

    fn layer_ids_from_ids(&self, ids: Vec<LayerId>) -> LayerIds {
        let ids = Multiple::from(ids);
        match ids.len() {
            0 => LayerIds::None,
            1 => LayerIds::One(ids.0[0]),
            n if n == self.num_layers() => LayerIds::All,
            _ => LayerIds::Multiple(ids),
        }
    }

    pub fn update_time(&self, _earliest: EventTime) {
        // self.storage.update_time(earliest);
    }

    /// Returns `None` if another thread is already staging this graph.
    pub fn try_stage_guard(&self) -> Option<ArcMutexGuard<RawMutex, ()>> {
        self.stage_lock.try_lock_arc()
    }

    /// Copy flushed data into `dst`.
    ///
    /// Creates `dst` if it does not exist. Callers must ensure all writes
    /// to be copied are on disk before calling this method.
    pub fn copy_to(&self, dst: &Path) -> Result<(), StorageError> {
        std::fs::create_dir_all(dst)?;
        let dst = GraphDir::from(dst);

        self.gid_resolver.copy_to(dst.gid_resolver())?;
        self.storage.copy_to(dst.path())?;

        if let Some(src) = self.graph_dir() {
            self.extension().copy_to(src, dst.path())?;
        }

        Ok(())
    }
}

/// Holds write locks across all segments in the graph for fast bulk ingestion.
pub struct WriteLockedGraph<'a, EXT>
where
    EXT: PersistenceStrategy<NS = NS<EXT>, ES = ES<EXT>, GS = GS<EXT>>,
    NS<EXT>: NodeSegmentOps<Extension = EXT>,
    ES<EXT>: EdgeSegmentOps<Extension = EXT>,
    GS<EXT>: GraphPropSegmentOps<Extension = EXT>,
{
    // Deadlock safety: node_type_index must be locked before node segments.
    pub node_type_index: WriteLockedNodeTypeIndex<EXT::NTI>,
    pub nodes: WriteLockedNodeSegments<'a, NS<EXT>>,
    pub edges: WriteLockedEdgeSegments<'a, ES<EXT>>,
    pub graph_props: WriteLockedGraphPropSegment<'a, GS<EXT>>,
    pub graph: &'a TemporalGraph<EXT>,
    _bulk_load: ArcRwLockWriteGuard<GraphState>,
}

impl<'a, EXT> WriteLockedGraph<'a, EXT>
where
    EXT: PersistenceStrategy<NS = NS<EXT>, ES = ES<EXT>, GS = GS<EXT>>,
    NS<EXT>: NodeSegmentOps<Extension = EXT>,
    ES<EXT>: EdgeSegmentOps<Extension = EXT>,
    GS<EXT>: GraphPropSegmentOps<Extension = EXT>,
{
    /// Locks every segment and keeps `bulk_load` until dropped.
    pub fn new(graph: &'a TemporalGraph<EXT>, bulk_load: ArcRwLockWriteGuard<GraphState>) -> Self {
        WriteLockedGraph {
            node_type_index: graph.storage.node_type_index().write_locked(),
            nodes: graph.storage.nodes().write_locked(),
            edges: graph.storage.edges().write_locked(),
            graph_props: graph.storage.graph_props().write_locked(),
            graph,
            _bulk_load: bulk_load,
        }
    }

    /// Releases the segment locks and returns the bulk load guard.
    pub fn into_bulk_load_guard(self) -> ArcRwLockWriteGuard<GraphState> {
        let WriteLockedGraph { _bulk_load, .. } = self;
        _bulk_load
    }

    pub fn graph(&self) -> &TemporalGraph<EXT> {
        self.graph
    }

    pub fn extend_nodes(&mut self, mut new_segments: Vec<ArcRwLockWriteGuard<MemNodeSegment>>) {
        let nodes = self.graph.storage.nodes();

        // segments are pushed concurrently from several threads, so the ids arrive in any order
        new_segments.sort_unstable_by_key(|segment| segment.segment_id());

        for new_segment in new_segments {
            let segment_id = new_segment.segment_id();
            let segment = nodes
                .get_segment(segment_id)
                .expect("locked segment must exist");

            self.nodes.push(WriteLockedNodeSegment::new(
                segment_id,
                nodes.stats(),
                nodes.max_segment_len(),
                segment,
                new_segment,
            ));
        }

        self.assert_all_nodes_locked();
    }

    pub fn extend_edges(&mut self, mut new_segments: Vec<ArcRwLockWriteGuard<MemEdgeSegment>>) {
        let edges = self.graph.storage.edges();

        // segments are pushed concurrently from several threads, so the ids arrive in any order
        new_segments.sort_unstable_by_key(|segment| segment.segment_id());

        for new_segment in new_segments {
            let segment_id = new_segment.segment_id();
            let segment = edges
                .get_segment(segment_id)
                .expect("locked segment must exist");

            self.edges.push(LockedEdgeSegment::new(
                segment_id,
                edges.max_page_len(),
                segment,
                edges.stats(),
                new_segment,
            ));
        }
        self.assert_all_edges_locked();
    }

    /// A node segment created without handing over its lock would let readers see its
    /// uninitialised nodes.
    pub fn assert_all_nodes_locked(&self) {
        assert_eq!(
            self.nodes.len(),
            self.graph.storage.nodes().num_segments(),
            "node segments were created during the bulk load without handing over their locks"
        );
    }

    /// An edge segment created without handing over its lock would let readers see its
    /// uninitialised edges.
    pub fn assert_all_edges_locked(&self) {
        assert_eq!(
            self.edges.len(),
            self.graph.storage.edges().num_segments(),
            "edge segments were created during the bulk load without handing over their locks"
        );
    }

    pub fn resize_segments_to_vid(&mut self, vid: VID) {
        let nodes = self.graph.storage.nodes();
        let (segment_id, _) = nodes.resolve_pos(vid);
        let new_segments = nodes.grow_locked(segment_id + 1);
        self.extend_nodes(new_segments);
    }

    pub fn resize_segments_to_eid(&mut self, eid: EID) {
        let (segment_id, _) = self.graph.storage.edges().resolve_pos(eid);
        let new_segments = self.graph.storage().edges().grow(segment_id + 1);
        self.extend_edges(new_segments)
    }

    pub fn edge_stats(&self) -> &Arc<GraphStats> {
        self.graph.storage().edges().stats()
    }

    pub fn node_stats(&self) -> &Arc<GraphStats> {
        self.graph.storage().nodes().stats()
    }

    /// Flush dirty in-memory segments to disk using the existing segment write locks.
    /// Logs a WAL checkpoint after all data is on disk.
    pub fn flush(&mut self) -> Result<(), StorageError> {
        self.graph.storage.save_config()?;

        self.graph.gid_resolver.flush()?;
        self.nodes.flush()?;
        self.node_type_index.flush()?;
        self.edges.flush()?;
        self.graph_props.flush()?;

        self.graph.storage.refresh_metadata()?;

        // Since the graph is fully flushed to disk, we can safely log a checkpoint.
        // Nothing to redo prior to this checkpoint since everything is on disk and
        // the graph is write-locked.
        let redo_lsn = None;
        let ext = self.graph.extension();
        let wal = ext.wal();
        let checkpoint_lsn = wal.log_checkpoint(redo_lsn)?;
        wal.flush(checkpoint_lsn)?;

        let control_file = ext.control_file();
        control_file.set_checkpoint(checkpoint_lsn);
        control_file.save()
    }
}
