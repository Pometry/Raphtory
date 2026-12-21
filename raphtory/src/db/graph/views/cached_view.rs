use crate::{
    core::entities::LayerIds,
    db::{
        api::{
            properties::internal::{
                InheritEdgePropertySchemaOps, InheritNodePropertySchemaOps, InheritPropertiesOps,
            },
            state::Index,
            view::internal::{
                time_semantics::filtered_edge::FilteredEdgeStorageOps, EdgeList,
                EdgeTimeSemanticsOps, FilterOps, GraphTimeSemanticsOps, GraphView, Immutable,
                IndexIds, IndexListOps, InheritEdgeHistoryFilter, InheritLayerOps,
                InheritMaterialize, InheritNodeHistoryFilter, InheritStorageOps,
                InheritTimeSemantics, InternalEdgeFilterOps, InternalEdgeLayerFilterOps,
                InternalExplodedEdgeFilterOps, InternalLayerOps, InternalNodeFilterOps, ListOps,
                NodeList, NodeTimeSemanticsOps, Static, TimeBounds,
            },
        },
        graph::views::layer_graph::LayeredGraph,
    },
    prelude::GraphViewOps,
    storage::core_ops::InheritCoreGraphOps,
};
use either::Either;
use raphtory_api::{
    core::{
        entities::{
            edges::edge_ref::Dir, properties::meta::STATIC_GRAPH_LAYER_ID, LayerId, EID, ELID, VID,
        },
        storage::{
            segmented_bitset::{SegmentedBitset, SegmentedBitsetMut},
            timeindex::{AsTime, EventTime, TimeIndexOps},
        },
        Direction,
    },
    inherit::Base,
};
use raphtory_storage::graph::{
    edges::edge_storage_ops::EdgeStorageOps, graph::GraphStorage, nodes::node_ref::NodeStorageRef,
};
use rayon::prelude::*;
use roaring::RoaringTreemap;
use std::{
    fmt::{Debug, Formatter},
    sync::Arc,
};
use storage::{
    api::nodes::{NodeEntryOps, NodeRefOps},
    EdgeEntryRef,
};

#[derive(Clone)]
pub struct CachedView<G> {
    pub(crate) graph: G,
    pub(crate) global_nodes_mask: SegmentedBitset,
    /// Every layer's edges.
    pub(crate) global_edges_mask: SegmentedBitset,
    pub(crate) layered_mask: Arc<[LayerMasks]>,
    /// Each layer's earliest and latest node times, by layer id like `layered_mask`.
    pub(crate) layer_bounds: Arc<[TimeBounds]>,
}

/// One layer's nodes and edges, and its exploded edges by event id when they are filtered.
pub(crate) type LayerMasks = (SegmentedBitset, SegmentedBitset, Option<RoaringTreemap>);

impl<G> Static for CachedView<G> {}

impl<G: Debug> Debug for CachedView<G> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedView")
            .field("graph", &self.graph)
            .finish()
    }
}

impl<'graph, G: GraphViewOps<'graph>> Base for CachedView<G> {
    type Base = G;
    #[inline(always)]
    fn base(&self) -> &Self::Base {
        &self.graph
    }
}

impl<'graph, G: GraphViewOps<'graph>> Immutable for CachedView<G> {}
impl<G: GraphView> InheritTimeSemantics for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritCoreGraphOps for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritPropertiesOps for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritNodePropertySchemaOps for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritEdgePropertySchemaOps for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritMaterialize for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritLayerOps for CachedView<G> {}

impl<'graph, G: GraphViewOps<'graph>> InheritStorageOps for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritNodeHistoryFilter for CachedView<G> {}
impl<'graph, G: GraphViewOps<'graph>> InheritEdgeHistoryFilter for CachedView<G> {}

impl<'graph, G: GraphViewOps<'graph>> CachedView<G> {
    pub fn new(graph: G) -> Self {
        Self::new_with_cancel(graph, || false).expect("never cancelled")
    }

    /// [`Self::new`], giving up with `None` once `cancel` returns true. `cancel` is checked for
    /// every node and edge visited, so it should be cheap (e.g. an atomic load).
    ///
    /// When the time index answers `graph`, each layer's nodes and edges are that layer's
    /// answer, checked only where it is not exact; otherwise every node of `graph` is checked
    /// in every layer, and every out-edge of the nodes kept.
    pub fn new_with_cancel(graph: G, cancel: impl Fn() -> bool + Sync) -> Option<Self> {
        if cancel() {
            return None;
        }
        // One view per layer of `graph`, indexed by layer id. Slot 0 is the private static layer,
        // which is viewed with no layers.
        let num_slots = graph.edge_meta().layer_meta().num_all_fields();
        let mut layered_graphs = vec![Some(LayeredGraph::new(&graph, LayerIds::None))];
        for id in graph.layer_ids().iter(num_slots) {
            if id == STATIC_GRAPH_LAYER_ID {
                continue;
            }
            if layered_graphs.len() <= id.0 {
                layered_graphs.resize_with(id.0 + 1, || None);
            }
            layered_graphs[id.0] = Some(LayeredGraph::new(&graph, LayerIds::One(id)));
        }
        // One snapshot for both passes, so the edges are those of the nodes just found.
        let storage = graph.core_graph().lock();
        let build = Build {
            graph: &graph,
            layered_graphs: &layered_graphs,
            storage: &storage,
            cancel: &cancel,
        };
        let indexed = graph.index_plan().is_some();
        let global_nodes_mask = build.global_nodes()?;
        let layered_node_masks = layered_graphs
            .iter()
            .enumerate()
            .map(|(id, layer)| match layer {
                None => Some(SegmentedBitsetMut::empty(storage.node_stride())),
                // the static layer has no answer of its own: its nodes have static properties,
                // which is cheap to check first
                Some(layer) if !indexed || id == STATIC_GRAPH_LAYER_ID.0 => {
                    build.layer_nodes_scanned(layer, &global_nodes_mask)
                }
                Some(layer) => build.layer_nodes_indexed(layer, &global_nodes_mask),
            })
            .collect::<Option<Vec<_>>>()?;
        // layer views reuse `node_list` (the global mask), so it must hold every layer's nodes
        debug_assert!(
            layered_node_masks
                .iter()
                .all(|nodes| nodes.is_subset(&global_nodes_mask)),
            "a layer shows a node the whole graph does not"
        );
        let exploded = graph.internal_exploded_edge_filtered();
        let (layered_edge_masks, exploded_masks) = match indexed {
            true => build.edges_indexed(&layered_node_masks, exploded)?,
            false => build.edges_scanned(&global_nodes_mask, &layered_node_masks, exploded)?,
        };
        if cancel() {
            return None;
        }

        let mut global_edges_mask = SegmentedBitsetMut::empty(storage.edge_stride());
        layered_edge_masks
            .iter()
            .for_each(|edges| global_edges_mask.union_with(edges));
        let layered_mask: Arc<[LayerMasks]> = layered_node_masks
            .into_par_iter()
            .zip(layered_edge_masks)
            .zip(exploded_masks)
            .enumerate()
            .map(|(id, ((nodes, edges), exploded_mask))| {
                // the static layer and missing layers get an empty exploded filter
                let named = id != STATIC_GRAPH_LAYER_ID.0 && layered_graphs[id].is_some();
                let exploded_filter = (!named || exploded).then(|| {
                    let mut events = exploded_mask;
                    events.optimize();
                    events
                });
                (optimized(nodes), optimized(edges), exploded_filter)
            })
            .collect();
        let layer_bounds = build.layer_bounds(&layered_mask)?;

        Some(Self {
            graph,
            global_nodes_mask,
            global_edges_mask: optimized(global_edges_mask),
            layered_mask,
            layer_bounds,
        })
    }
}

/// What building a cached view reads.
struct Build<'a, G, C> {
    graph: &'a G,
    layered_graphs: &'a [Option<LayeredGraph<&'a G>>],
    storage: &'a GraphStorage,
    cancel: &'a C,
}

impl<'graph, G: GraphView, C: Fn() -> bool + Sync> Build<'graph, G, C> {
    fn node_mask(&self) -> SegmentedBitsetMut {
        SegmentedBitsetMut::empty(self.storage.node_stride())
    }

    /// The ids of `nodes` that `keep` keeps, checked in parallel.
    fn kept_nodes(
        &self,
        nodes: NodeList,
        keep: impl Fn(VID, NodeStorageRef) -> bool + Sync,
    ) -> Option<SegmentedBitsetMut> {
        nodes
            .nodes_par_iter(self.storage)
            .try_fold(
                || self.node_mask(),
                |mut kept, vid| {
                    if (self.cancel)() {
                        return None;
                    }
                    let node = self.storage.try_core_node(vid);
                    if node.is_some_and(|node| keep(vid, node.as_ref())) {
                        kept.insert(vid.index());
                    }
                    Some(kept)
                },
            )
            .try_reduce(
                || self.node_mask(),
                |mut kept, other| {
                    kept.union_with(&other);
                    Some(kept)
                },
            )
    }

    /// The nodes of the whole view: its list, checked unless it is exactly its nodes.
    fn global_nodes(&self) -> Option<SegmentedBitset> {
        let (list, trusted) = self.graph.trusted_node_list();
        if trusted {
            if let NodeList::List { elems } = &list {
                if let Some(ids) = elems.segmented() {
                    return Some(ids.clone());
                }
            }
        }
        let graph = self.graph;
        let kept = self.kept_nodes(list, |_, node| trusted || graph.filter_node(node))?;
        Some(optimized(kept))
    }

    /// A layer's nodes, each node of the whole view checked in the layer.
    fn layer_nodes_scanned(
        &self,
        layer: &LayeredGraph<&G>,
        global: &SegmentedBitset,
    ) -> Option<SegmentedBitsetMut> {
        let nodes = NodeList::List {
            elems: Index::from_segmented(global.clone(), true),
        };
        self.kept_nodes(nodes, |_, node| layer.filter_node(node))
    }

    /// A layer's nodes from its time index answer, checked unless it is exact; a layer only
    /// shows nodes the whole view shows.
    fn layer_nodes_indexed(
        &self,
        layer: &LayeredGraph<&G>,
        global: &SegmentedBitset,
    ) -> Option<SegmentedBitsetMut> {
        let Some((list, exact)) = layer.index_node_list() else {
            return self.layer_nodes_scanned(layer, global);
        };
        self.kept_nodes(list, |vid, node| {
            global.contains(vid.index()) && (exact || layer.filter_node(node))
        })
    }

    /// Each layer's edges from its time index answer: an edge whose endpoints the layer shows,
    /// checked unless the answer is exact; and its exploded edges' event ids when `exploded`.
    fn edges_indexed(
        &self,
        node_masks: &[SegmentedBitsetMut],
        exploded: bool,
    ) -> Option<EdgeMasks> {
        let stride = self.storage.edge_stride();
        let edges = self.storage.owned_edges();
        let mut masks = Vec::with_capacity(self.layered_graphs.len());
        let mut events = Vec::with_capacity(self.layered_graphs.len());
        for (id, layer) in self.layered_graphs.iter().enumerate() {
            let answer = match layer {
                Some(layer) if id != STATIC_GRAPH_LAYER_ID.0 => layer.index_edge_list(),
                _ => None,
            };
            let (Some(layer), Some((EdgeList::List { elems }, exact))) = (layer, answer) else {
                // the static layer holds no edges, and a missing layer is not in the view
                masks.push(SegmentedBitsetMut::empty(stride));
                events.push(RoaringTreemap::new());
                continue;
            };
            let nodes = &node_masks[id];
            let edges = &edges;
            let (mask, exploded_ids) = elems
                .into_par_iter()
                .try_fold(
                    || (SegmentedBitsetMut::empty(stride), RoaringTreemap::new()),
                    |(mut mask, mut exploded_ids), eid| {
                        if (self.cancel)() {
                            return None;
                        }
                        let edge = edges.edge(Either::Left(eid), Dir::Out);
                        if nodes.contains(edge.src().index())
                            && nodes.contains(edge.dst().index())
                            && (exact || layer.filter_edge_except_nodes(edge))
                        {
                            mask.insert(eid.0);
                            if exploded {
                                exploded_ids.extend(exploded_events(self.graph, layer, edge));
                            }
                        }
                        Some((mask, exploded_ids))
                    },
                )
                .try_reduce(
                    || (SegmentedBitsetMut::empty(stride), RoaringTreemap::new()),
                    |(mut mask, mut exploded_ids), (other, other_ids)| {
                        mask.union_with(&other);
                        exploded_ids |= other_ids;
                        Some((mask, exploded_ids))
                    },
                )?;
            masks.push(mask);
            events.push(exploded_ids);
        }
        Some((masks, events))
    }

    /// Each layer's edges from the out-edges of the whole view's nodes: every surviving edge
    /// leaves a surviving node in one of the view's layers. Endpoints are checked against the
    /// layer's nodes rather than the node filter, for efficiency.
    fn edges_scanned(
        &self,
        global: &SegmentedBitset,
        node_masks: &[SegmentedBitsetMut],
        exploded: bool,
    ) -> Option<EdgeMasks> {
        let layers = self.layered_graphs.len();
        let stride = self.storage.edge_stride();
        let edge_masks = || vec![SegmentedBitsetMut::empty(stride); layers];
        let event_masks = || vec![RoaringTreemap::new(); layers];
        let edges = self.storage.owned_edges();
        let nodes = self.storage.core_nodes();
        let (edges, nodes, layer_ids) = (&edges, &nodes, self.graph.layer_ids());
        Index::from_segmented(global.clone(), true)
            .into_par_iter()
            .flat_map_iter(|vid| {
                nodes
                    .node_entry(vid)
                    .edges_iter(layer_ids, Direction::OUT)
                    .map(|edge| edges.edge(Either::Right(edge), edge.dir()))
            })
            .try_fold(
                || (edge_masks(), event_masks()),
                |(mut masks, mut exploded_masks), edge| {
                    if (self.cancel)() {
                        return None;
                    }
                    let (src, dst) = (edge.src().index(), edge.dst().index());
                    for id in edge.layer_ids_iter(layer_ids).map(|id| id.0) {
                        let Some(Some(layer)) = self.layered_graphs.get(id) else {
                            // this layer is filtered out in this graph view
                            continue;
                        };
                        let nodes = &node_masks[id];
                        if nodes.contains(src)
                            && nodes.contains(dst)
                            && layer.filter_edge_except_nodes(edge)
                        {
                            masks[id].insert(edge.eid().0);
                            if exploded {
                                exploded_masks[id].extend(exploded_events(self.graph, layer, edge));
                            }
                        }
                    }
                    Some((masks, exploded_masks))
                },
            )
            .try_reduce(
                || (edge_masks(), event_masks()),
                |(masks, mut exploded_masks), (other_masks, other_exploded_masks)| {
                    for (mask, other) in exploded_masks.iter_mut().zip(other_exploded_masks) {
                        *mask |= other;
                    }
                    Some((union(masks, other_masks), exploded_masks))
                },
            )
    }
}

impl<'graph, G: GraphViewOps<'graph>, C: Fn() -> bool + Sync> Build<'_, G, C> {
    /// Each layer's earliest and latest node times, over the nodes it shows: what
    /// `earliest_time` and `latest_time` would find node by node in that layer.
    fn layer_bounds(&self, masks: &[LayerMasks]) -> Option<Arc<[TimeBounds]>> {
        let bounds = masks
            .iter()
            .zip(self.layered_graphs)
            .map(|((nodes, _, _), layer)| {
                let Some(layer) = layer else {
                    return Some((None, None));
                };
                let semantics = layer.node_time_semantics();
                Index::from_segmented(nodes.clone(), true)
                    .into_par_iter()
                    .map(|vid| {
                        if (self.cancel)() {
                            return None;
                        }
                        let node = self.storage.core_node(vid);
                        Some((
                            semantics.node_earliest_time(node.as_ref(), layer),
                            semantics.node_latest_time(node.as_ref(), layer),
                        ))
                    })
                    .try_reduce(|| (None, None), |a, b| Some(widest(a, b)))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(bounds.into())
    }
}

/// The bounds that hold both `a` and `b`.
fn widest(a: TimeBounds, b: TimeBounds) -> TimeBounds {
    let earliest = match (a.0, b.0) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    };
    (earliest, a.1.max(b.1))
}

/// Per layer, its edges and its exploded edges' event ids.
type EdgeMasks = (Vec<SegmentedBitsetMut>, Vec<RoaringTreemap>);

/// The event ids of `edge`'s exploded edges and deletions in `layer`; they are not in storage
/// order. The deletions are kept explicitly: `edge_exploded` lists additions only, and a
/// persistent view that lost them would keep the edge alive past its deletions.
fn exploded_events<'a, G: GraphView>(
    graph: &'a G,
    layer: &'a LayeredGraph<&'a G>,
    edge: EdgeEntryRef<'a>,
) -> impl Iterator<Item = u64> + 'a {
    let additions = graph
        .edge_time_semantics()
        .edge_exploded(edge, layer, layer.layer_ids())
        .map(|(t, _)| t.i() as u64);
    let deletions = edge
        .filtered_deletions_iter(layer, layer.layer_ids())
        .flat_map(|(_, deletions)| deletions.iter().map(|t| t.i() as u64));
    additions.chain(deletions)
}

impl<G> CachedView<G> {
    /// Whether one of `layer_ids` shows edge `eid`; all of them is the union of every layer's.
    #[inline]
    fn edge_in_layers(&self, eid: EID, layer_ids: &LayerIds) -> bool {
        let in_layer = |id: usize| {
            self.layered_mask
                .get(id)
                .is_some_and(|(_, edges, _)| edges.contains(eid.0))
        };
        match layer_ids {
            LayerIds::None => false,
            LayerIds::All => self.global_edges_mask.contains(eid.0),
            LayerIds::One(id) => in_layer(id.0),
            LayerIds::Multiple(ids) => ids.iter().any(|id| in_layer(id.0)),
        }
    }
}

/// Run-length encode where that is smaller: masks of mostly visible ids shrink a lot.
fn optimized(mut mask: SegmentedBitsetMut) -> SegmentedBitset {
    for segment in mask.segments_mut() {
        segment.optimize();
    }
    mask.freeze()
}

fn union(
    mut masks: Vec<SegmentedBitsetMut>,
    others: Vec<SegmentedBitsetMut>,
) -> Vec<SegmentedBitsetMut> {
    for (mask, other) in masks.iter_mut().zip(&others) {
        mask.union_with(other);
    }
    masks
}

impl<'graph, G: GraphViewOps<'graph>> ListOps for CachedView<G> {
    /// The global mask, shared rather than copied.
    fn node_list(&self) -> NodeList {
        NodeList::List {
            elems: Index::from_segmented(self.global_nodes_mask.clone(), true),
        }
    }

    /// Every layer's edges, shared rather than copied.
    fn edge_list(&self) -> EdgeList {
        EdgeList::List {
            elems: Index::from_segmented(self.global_edges_mask.clone(), true),
        }
    }

    /// The widest bounds of the layers, chosen as the node filter chooses them: a node is seen
    /// in some layers iff it is seen in one of them, at the times of each.
    fn cached_time_bounds(&self, layer_ids: &LayerIds) -> Option<TimeBounds> {
        let layer = |id: usize| self.layer_bounds.get(id).copied();
        let bounds: Box<dyn Iterator<Item = TimeBounds>> = match layer_ids {
            LayerIds::None => Box::new(layer(STATIC_GRAPH_LAYER_ID.0).into_iter()),
            LayerIds::All => Box::new(self.layer_bounds.iter().copied()),
            LayerIds::One(id) => Box::new(layer(id.0).into_iter()),
            LayerIds::Multiple(ids) => Box::new(ids.iter().filter_map(|id| layer(id.0))),
        };
        Some(bounds.fold((None, None), widest))
    }

    /// The layers' rows, chosen as the node and edge filters choose them.
    fn cached_rows(&self, layer_ids: &LayerIds, ids: IndexIds) -> Option<SegmentedBitset> {
        let (all, stride) = match ids {
            IndexIds::Nodes => (&self.global_nodes_mask, self.global_nodes_mask.stride()),
            IndexIds::Edges => (&self.global_edges_mask, self.global_edges_mask.stride()),
        };
        let layer = |id: usize| {
            self.layered_mask
                .get(id)
                .map(|(nodes, edges, _)| match ids {
                    IndexIds::Nodes => nodes.clone(),
                    IndexIds::Edges => edges.clone(),
                })
                .unwrap_or_else(|| SegmentedBitset::empty_frozen(stride))
        };
        Some(match layer_ids {
            LayerIds::None => layer(STATIC_GRAPH_LAYER_ID.0),
            LayerIds::All => all.clone(),
            LayerIds::One(id) => layer(id.0),
            LayerIds::Multiple(ids) => ids
                .iter()
                .fold(SegmentedBitset::empty_frozen(stride), |rows, id| {
                    rows.union(&layer(id.0))
                }),
        })
    }
}

impl<'graph, G: GraphViewOps<'graph>> InternalExplodedEdgeFilterOps for CachedView<G> {
    fn internal_exploded_edge_filtered(&self) -> bool {
        self.graph.internal_exploded_edge_filtered()
    }

    fn internal_exploded_filter_edge_list_trusted(&self) -> bool {
        self.graph.internal_exploded_filter_edge_list_trusted()
    }

    fn internal_filter_exploded_edge(
        &self,
        eid: ELID,
        t: EventTime,
        _layer_ids: &LayerIds,
    ) -> bool {
        self.layered_mask
            .get(eid.layer().0)
            .is_some_and(|(_, _, exploded_filter)| {
                exploded_filter
                    .as_ref()
                    .is_none_or(|filter| filter.contains(t.i() as u64))
            })
    }

    fn node_filter_includes_exploded_edge_filter(&self) -> bool {
        true
    }

    fn edge_filter_includes_exploded_edge_filter(&self) -> bool {
        true
    }

    fn edge_layer_filter_includes_exploded_edge_filter(&self) -> bool {
        true
    }
}

impl<'graph, G: GraphViewOps<'graph>> InternalEdgeLayerFilterOps for CachedView<G> {
    fn internal_edge_layer_filtered(&self) -> bool {
        self.graph.internal_edge_layer_filtered()
    }

    fn internal_layer_filter_edge_list_trusted(&self) -> bool {
        self.graph.internal_layer_filter_edge_list_trusted()
    }

    fn internal_filter_edge_layer(&self, edge: EdgeEntryRef, layer: LayerId) -> bool {
        self.layered_mask
            .get(layer.0)
            .is_some_and(|(_, edge_filter, _)| edge_filter.contains(edge.eid().0))
    }

    fn node_filter_includes_edge_layer_filter(&self) -> bool {
        true
    }

    fn edge_filter_includes_edge_layer_filter(&self) -> bool {
        true
    }

    fn exploded_edge_filter_includes_edge_layer_filter(&self) -> bool {
        true
    }
}
impl<'graph, G: GraphViewOps<'graph>> InternalEdgeFilterOps for CachedView<G> {
    #[inline]
    fn internal_edge_filtered(&self) -> bool {
        self.graph.internal_edge_filtered()
    }

    #[inline]
    fn internal_edge_list_trusted(&self) -> bool {
        self.graph.internal_edge_list_trusted()
    }

    #[inline]
    fn internal_filter_edge(&self, edge: EdgeEntryRef, layer_ids: &LayerIds) -> bool {
        self.edge_in_layers(edge.eid(), layer_ids)
    }

    /// The masks hold every filter of the view, the window included, so the id alone answers:
    /// an adjacency walk need not load the edge.
    #[inline]
    fn internal_filter_edge_id(&self, eid: EID, layer_ids: &LayerIds) -> Option<bool> {
        Some(self.edge_in_layers(eid, layer_ids))
    }
    fn edge_filter_includes_window_filter(&self) -> bool {
        true
    }

    fn edge_layer_filter_includes_edge_filter(&self) -> bool {
        true
    }

    fn exploded_edge_filter_includes_edge_filter(&self) -> bool {
        true
    }

    fn node_filter_includes_edge_filter(&self) -> bool {
        true
    }
}

impl<'graph, G: GraphViewOps<'graph>> InternalNodeFilterOps for CachedView<G> {
    fn internal_nodes_filtered(&self) -> bool {
        self.graph.internal_nodes_filtered()
    }
    fn internal_node_list_trusted(&self) -> bool {
        true
    }

    fn edge_filter_includes_node_filter(&self) -> bool {
        true
    }

    fn edge_layer_filter_includes_node_filter(&self) -> bool {
        true
    }

    fn exploded_edge_filter_includes_node_filter(&self) -> bool {
        true
    }

    #[inline]
    fn internal_filter_node(&self, node: NodeStorageRef, layer_ids: &LayerIds) -> bool {
        match layer_ids {
            // The unlayered nodes should still be returned when no layer is selected
            LayerIds::None => self
                .layered_mask
                .get(STATIC_GRAPH_LAYER_ID.0)
                .is_some_and(|(nodes, _, _)| nodes.contains(node.vid().index())),
            LayerIds::All => self.global_nodes_mask.contains(node.vid().index()),
            LayerIds::One(id) => self
                .layered_mask
                .get(id.0)
                .map(|(nodes, _, _)| nodes.contains(node.vid().index()))
                .unwrap_or(false),
            LayerIds::Multiple(multiple) => multiple.iter().any(|id| {
                self.layered_mask
                    .get(id.0)
                    .map(|(nodes, _, _)| nodes.contains(node.vid().index()))
                    .unwrap_or(false)
            }),
        }
    }

    fn node_filter_includes_window_filter(&self) -> bool {
        true
    }
}
