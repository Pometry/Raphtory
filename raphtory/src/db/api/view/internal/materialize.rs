use crate::{
    core::storage::timeindex::EventTime,
    db::{
        api::view::internal::*,
        graph::{graph::Graph, views::deletion_graph::PersistentGraph},
    },
    errors::GraphError,
    prelude::*,
};
use raphtory_api::{iter::BoxedLIter, GraphType};
use raphtory_storage::{
    graph::graph::GraphStorage, mutation::InheritMutationOps, stage::Stageable,
};
use std::ops::Range;

#[cfg(feature = "io")]
use {raphtory_api::core::storage::graph_folder::GraphPaths, storage::Args};

#[derive(Clone)]
pub enum MaterializedGraph {
    EventGraph(Graph),
    PersistentGraph(PersistentGraph),
}

macro_rules! for_all {
    ($value:expr, $pattern:pat => $result:expr) => {
        match $value {
            MaterializedGraph::EventGraph($pattern) => $result,
            MaterializedGraph::PersistentGraph($pattern) => $result,
        }
    };
}

impl From<Graph> for MaterializedGraph {
    fn from(value: Graph) -> Self {
        MaterializedGraph::EventGraph(value)
    }
}

impl From<PersistentGraph> for MaterializedGraph {
    fn from(value: PersistentGraph) -> Self {
        MaterializedGraph::PersistentGraph(value)
    }
}

impl Base for MaterializedGraph {
    type Base = Arc<Storage>;

    fn base(&self) -> &Self::Base {
        match self {
            MaterializedGraph::EventGraph(g) => &g.inner,
            MaterializedGraph::PersistentGraph(g) => &g.0,
        }
    }
}

impl InheritCoreGraphOps for MaterializedGraph {}
impl InheritLayerOps for MaterializedGraph {}
impl InheritListOps for MaterializedGraph {}

impl InheritPropertiesOps for MaterializedGraph {}
impl InheritNodePropertySchemaOps for MaterializedGraph {}
impl InheritEdgePropertySchemaOps for MaterializedGraph {}

impl InheritNodeFilterOps for MaterializedGraph {}
impl InheritAllEdgeFilterOps for MaterializedGraph {}

impl InternalMaterialize for MaterializedGraph {
    fn graph_type(&self) -> GraphType {
        match self {
            MaterializedGraph::EventGraph(_) => GraphType::EventGraph,
            MaterializedGraph::PersistentGraph(_) => GraphType::PersistentGraph,
        }
    }
}

impl InheritMutationOps for MaterializedGraph {}

impl Debug for MaterializedGraph {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut builder = f.debug_tuple("MaterializedGraph");
        for_all!(self, g => builder.field(g)).finish()
    }
}

impl Static for MaterializedGraph {}

impl MaterializedGraph {
    /// How many handles share this graph's storage, this one included. Every clone of the graph
    /// holds one, and so does every view built over a clone.
    pub fn storage_ref_count(&self) -> usize {
        match self {
            MaterializedGraph::EventGraph(g) => Arc::strong_count(&g.inner),
            MaterializedGraph::PersistentGraph(g) => Arc::strong_count(&g.0),
        }
    }

    /// A read-only handle to this graph: reads skip per-access segment locking and
    /// mutations fail with `Immutable::ReadLockedImmutable`.
    pub fn read_only(&self) -> Self {
        match self {
            MaterializedGraph::EventGraph(g) => MaterializedGraph::EventGraph(g.read_only()),
            MaterializedGraph::PersistentGraph(g) => {
                MaterializedGraph::PersistentGraph(g.read_only())
            }
        }
    }

    pub fn into_events(self) -> Option<Graph> {
        match self {
            MaterializedGraph::EventGraph(g) => Some(g),
            MaterializedGraph::PersistentGraph(_) => None,
        }
    }
    pub fn into_persistent(self) -> Option<PersistentGraph> {
        match self {
            MaterializedGraph::EventGraph(_) => None,
            MaterializedGraph::PersistentGraph(g) => Some(g),
        }
    }

    #[cfg(feature = "io")]
    pub fn load(path: &(impl GraphPaths + ?Sized)) -> Result<Self, GraphError> {
        let graph_meta = path.read_graph_meta()?;

        if graph_meta.meta.is_diskgraph {
            match graph_meta.meta.graph_type {
                GraphType::EventGraph => Ok(Self::EventGraph(Graph::load(path)?)),
                GraphType::PersistentGraph => {
                    Ok(Self::PersistentGraph(PersistentGraph::load(path)?))
                }
            }
        } else {
            Err(GraphError::NotADiskGraph)
        }
    }

    #[cfg(feature = "io")]
    pub fn load_with_config(
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        let graph_meta = path.read_graph_meta()?;

        if graph_meta.meta.is_diskgraph {
            match graph_meta.meta.graph_type {
                GraphType::EventGraph => Ok(Self::EventGraph(Graph::load_with_config(path, args)?)),
                GraphType::PersistentGraph => Ok(Self::PersistentGraph(
                    PersistentGraph::load_with_config(path, args)?,
                )),
            }
        } else {
            Err(GraphError::NotADiskGraph)
        }
    }

    #[cfg(feature = "io")]
    pub fn load_read_only_with_config(
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        let graph_meta = path.read_graph_meta()?;

        if graph_meta.meta.is_diskgraph {
            match graph_meta.meta.graph_type {
                GraphType::EventGraph => Ok(Self::EventGraph(Graph::load_read_only_with_config(
                    path, args,
                )?)),
                GraphType::PersistentGraph => Ok(Self::PersistentGraph(
                    PersistentGraph::load_read_only_with_config(path, args)?,
                )),
            }
        } else {
            Err(GraphError::NotADiskGraph)
        }
    }
}

impl InternalStorageOps for MaterializedGraph {
    fn get_storage(&self) -> Option<&Storage> {
        for_all!(self, g => g.get_storage())
    }

    fn disk_storage_path(&self) -> Option<&Path> {
        for_all!(self, g => g.disk_storage_path())
    }
}

impl GraphTimeSemanticsOps for MaterializedGraph {
    fn node_time_semantics(&self) -> TimeSemantics {
        for_all!(self, g => g.node_time_semantics())
    }

    fn edge_time_semantics(&self) -> TimeSemantics {
        for_all!(self, g => g.edge_time_semantics())
    }

    #[inline]
    fn window_filtered(&self) -> bool {
        false
    }

    fn view_start(&self) -> Option<EventTime> {
        for_all!(self, g => g.view_start())
    }

    fn view_end(&self) -> Option<EventTime> {
        for_all!(self, g => g.view_end())
    }

    fn view_ranges(&self) -> TimeRanges {
        TimeRanges::all()
    }

    fn earliest_time_global(&self) -> Option<i64> {
        for_all!(self, g => g.earliest_time_global())
    }

    fn latest_time_global(&self) -> Option<i64> {
        for_all!(self, g => g.latest_time_global())
    }

    fn earliest_time_window(&self, start: EventTime, end: EventTime) -> Option<i64> {
        for_all!(self, g => g.earliest_time_window(start, end))
    }

    fn latest_time_window(&self, start: EventTime, end: EventTime) -> Option<i64> {
        for_all!(self, g => g.latest_time_window(start, end))
    }

    fn has_temporal_prop(&self, prop_id: usize) -> bool {
        for_all!(self, g => g.has_temporal_prop(prop_id))
    }

    fn temporal_prop_iter(&self, prop_id: usize) -> BoxedLIter<'_, (EventTime, Prop)> {
        for_all!(self, g => g.temporal_prop_iter(prop_id))
    }

    fn has_temporal_prop_window(&self, prop_id: usize, w: Range<EventTime>) -> bool {
        for_all!(self, g => g.has_temporal_prop_window(prop_id, w))
    }

    fn temporal_prop_iter_window(
        &self,
        prop_id: usize,
        start: EventTime,
        end: EventTime,
    ) -> BoxedLIter<'_, (EventTime, Prop)> {
        for_all!(self, g => g.temporal_prop_iter_window(prop_id, start, end))
    }

    fn temporal_prop_iter_window_rev(
        &self,
        prop_id: usize,
        start: EventTime,
        end: EventTime,
    ) -> BoxedLIter<'_, (EventTime, Prop)> {
        for_all!(self, g => g.temporal_prop_iter_window_rev(prop_id, start, end))
    }

    fn temporal_prop_last_at(&self, prop_id: usize, t: EventTime) -> Option<(EventTime, Prop)> {
        for_all!(self, g => g.temporal_prop_last_at(prop_id, t))
    }

    fn temporal_prop_last_at_window(
        &self,
        prop_id: usize,
        t: EventTime,
        w: Range<EventTime>,
    ) -> Option<(EventTime, Prop)> {
        for_all!(self, g => g.temporal_prop_last_at_window(prop_id, t, w))
    }
}

pub trait InternalMaterialize {
    fn new_base_graph(&self, graph: GraphStorage) -> MaterializedGraph {
        match self.graph_type() {
            GraphType::EventGraph => MaterializedGraph::EventGraph(Graph::from(graph)),
            GraphType::PersistentGraph => {
                MaterializedGraph::PersistentGraph(PersistentGraph::from(graph))
            }
        }
    }

    fn graph_type(&self) -> GraphType;
}

pub trait InheritMaterialize: Base {}

impl<G: InheritMaterialize> InternalMaterialize for G
where
    G::Base: InternalMaterialize,
{
    #[inline]
    fn new_base_graph(&self, graph: GraphStorage) -> MaterializedGraph {
        self.base().new_base_graph(graph)
    }

    #[inline]
    fn graph_type(&self) -> GraphType {
        self.base().graph_type()
    }
}

impl Stageable for MaterializedGraph {
    fn from_storage(src: &Self, storage: GraphStorage) -> Self {
        src.new_base_graph(storage)
    }
}
