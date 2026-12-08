use crate::{
    db::api::view::internal::{
        EdgeTimeSemanticsOps, FilterOps, FilterState, FilterVariants, GraphView, InnerFilterOps,
    },
    prelude::GraphViewOps,
};
use either::Either;
use itertools::Itertools;
use raphtory_api::core::{
    entities::{edges::edge_ref::EdgeRef, LayerIds, ELID, VID},
    storage::timeindex::{EventTime, TimeIndexOps},
    Direction,
};
use raphtory_storage::core_ops::CoreGraphOps;
use std::ops::Range;
use storage::{
    api::nodes::{NodeEntryOps, NodeRefOps},
    generic_time_ops::{LayerIter, LayerIter::WithStatic},
};

#[derive(Debug, Clone)]
pub struct NodeHistory<'a, G> {
    pub(crate) edge_history: storage::NodeEdgeAdditions<'a>,
    pub(crate) additions: storage::NodePropAdditions<'a>,
    pub(crate) deletions: storage::NodeDeletions<'a>,
    pub(crate) view: G,
}

#[derive(Debug, Clone)]
pub struct NodeEdgeHistory<'a, G> {
    pub(crate) additions: storage::NodeEdgeAdditions<'a>,
    pub(crate) view: G,
}

#[derive(Debug, Clone)]
pub struct NodePropHistory<'a, G> {
    pub(crate) additions: storage::NodePropAdditions<'a>,
    pub(crate) view: G,
}

pub type NodeDeletionsHistory<'a> = storage::NodeDeletions<'a>;

impl<'a, G: Clone> NodeHistory<'a, G> {
    pub fn edge_history(&self) -> NodeEdgeHistory<'a, G> {
        NodeEdgeHistory {
            additions: self.edge_history.clone(),
            view: self.view.clone(),
        }
    }

    pub fn prop_history(&self) -> NodePropHistory<'a, G> {
        NodePropHistory {
            additions: self.additions.clone(),
            view: self.view.clone(),
        }
    }

    pub fn deletions_history(&self) -> NodeDeletionsHistory<'a> {
        self.deletions.clone()
    }
}

fn handle_update_iter<'graph, G: GraphViewOps<'graph>>(
    iter: impl Iterator<Item = (EventTime, ELID)> + 'graph,
    view: G,
) -> impl Iterator<Item = (EventTime, ELID)> + 'graph {
    if view.filtered() {
        let time_semantics = view.edge_time_semantics();
        Either::Left(
            iter.filter_map(move |(t, e)| time_semantics.handle_edge_update_filter(t, e, &view)),
        )
    } else {
        Either::Right(iter)
    }
}

impl<'a, G: GraphViewOps<'a>> NodeEdgeHistory<'a, G> {
    pub fn history(&self) -> impl Iterator<Item = (EventTime, ELID)> + use<'a, G> {
        handle_update_iter(self.additions.clone().edge_events(), self.view.clone())
    }

    pub fn history_rev(&self) -> impl Iterator<Item = (EventTime, ELID)> + use<'a, G> {
        handle_update_iter(self.additions.clone().edge_events_rev(), self.view.clone())
    }
}

impl<'a, G: GraphViewOps<'a>> TimeIndexOps<'a> for NodePropHistory<'a, G> {
    type IndexType = EventTime;
    type RangeType = Self;

    fn active(&self, w: Range<Self::IndexType>) -> bool {
        self.additions.active(w)
    }

    fn range(&self, w: Range<Self::IndexType>) -> Self::RangeType {
        let additions = self.additions.range(w);
        NodePropHistory {
            additions,
            view: self.view.clone(),
        }
    }

    fn iter(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'a {
        self.additions.iter()
    }

    fn iter_rev(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'a {
        self.additions.iter_rev()
    }

    fn len(&self) -> usize {
        self.additions.len()
    }

    fn is_empty(&self) -> bool {
        self.additions.is_empty()
    }

    fn last(&self) -> Option<Self::IndexType> {
        self.additions.last()
    }

    fn first(&self) -> Option<Self::IndexType> {
        self.additions.first()
    }
}

impl<'a, G: GraphViewOps<'a>> TimeIndexOps<'a> for NodeEdgeHistory<'a, G> {
    type IndexType = EventTime;
    type RangeType = Self;

    fn active(&self, w: Range<Self::IndexType>) -> bool {
        !self.range(w).is_empty()
    }

    fn range(&self, w: Range<Self::IndexType>) -> Self::RangeType {
        let additions = self.additions.range(w);
        NodeEdgeHistory {
            additions,
            view: self.view.clone(),
        }
    }

    fn iter(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'a {
        self.history().map(|(t, _)| t)
    }

    fn last(&self) -> Option<Self::IndexType> {
        if self.view.filtered() {
            self.clone().iter_rev().next()
        } else {
            self.additions.last()
        }
    }

    fn first(&self) -> Option<Self::IndexType> {
        if self.view.filtered() {
            self.clone().iter().next()
        } else {
            self.additions.first()
        }
    }

    fn iter_rev(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'a {
        self.history_rev().map(|(t, _)| t)
    }

    fn len(&self) -> usize {
        if matches!(
            self.view.filter_state(),
            FilterState::Neither | FilterState::Window
        ) {
            self.additions.len()
        } else {
            self.history().count()
        }
    }

    fn is_empty(&self) -> bool {
        if matches!(
            self.view.filter_state(),
            FilterState::Neither | FilterState::Window
        ) {
            self.additions.is_empty()
        } else {
            self.history().next().is_none()
        }
    }
}

impl<'b, G: GraphViewOps<'b>> TimeIndexOps<'b> for NodeHistory<'b, G> {
    type IndexType = EventTime;
    type RangeType = Self;

    fn active(&self, w: Range<Self::IndexType>) -> bool {
        self.deletions_history().active(w.clone())
            || self.prop_history().active(w.clone())
            || self.edge_history().active(w)
    }

    fn last(&self) -> Option<Self::IndexType> {
        self.deletions_history()
            .last()
            .max(self.prop_history().last().max(self.edge_history().last()))
    }

    fn range(&self, w: Range<Self::IndexType>) -> Self {
        let edge_history = self.edge_history.range(w.clone());
        let additions = self.additions.range(w.clone());
        let deletions = self.deletions.range(w);
        let view = self.view.clone();
        NodeHistory {
            edge_history,
            additions,
            deletions,
            view,
        }
    }

    fn iter(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'b {
        self.prop_history()
            .iter()
            .merge(self.edge_history().iter())
            .merge(self.deletions_history().iter())
    }

    fn iter_rev(self) -> impl Iterator<Item = Self::IndexType> + Send + Sync + 'b {
        self.prop_history()
            .iter_rev()
            .merge_by(self.edge_history().iter_rev(), |t1, t2| t1 >= t2)
            .merge_by(self.deletions_history().iter_rev(), |t1, t2| t1 >= t2)
    }

    fn len(&self) -> usize {
        self.prop_history().len() + self.edge_history().len() + self.deletions_history().len()
    }

    fn is_empty(&self) -> bool {
        self.prop_history().is_empty()
            && self.edge_history().is_empty()
            && self.deletions_history().is_empty()
    }
}

pub trait FilteredNodeStorageOps<'a>:
    NodeRefOps<
    'a,
    Additions = storage::NodePropAdditions<'a>,
    EdgeAdditions = storage::NodeEdgeAdditions<'a>,
    Deletions = storage::NodeDeletions<'a>,
    TProps = storage::NodeTProps<'a>,
>
{
    /// Get a filtered view of the update history of the node
    ///
    /// Note that this is an internal API that does not apply the window filtering!
    fn history<G: GraphView + 'a>(self, view: G, layer_ids: &'a LayerIds) -> NodeHistory<'a, G> {
        // Nodes added without a specific layer go to STATIC_GRAPH_LAYER_ID and should appear
        // active in any layer-restricted view. Nodes added with an explicit layer only appear
        // in that layer's view.
        let additions = self.node_additions(LayerIter::WithStatic(layer_ids));
        let edge_history = self.edge_additions(layer_ids);
        let deletions = self.node_deletions(layer_ids);
        NodeHistory {
            edge_history,
            additions,
            deletions,
            view,
        }
    }

    fn edge_history<G: GraphView + 'a>(
        self,
        view: G,
        layer_ids: &'a LayerIds,
    ) -> NodeEdgeHistory<'a, G> {
        self.history(view, layer_ids).edge_history()
    }

    fn filtered_edges_iter<G: GraphView + 'a>(
        self,
        view: &'a G,
        layer_ids: &'a LayerIds,
        dir: Direction,
    ) -> impl Iterator<Item = EdgeRef> + 'a {
        let iter = self.edges_iter(layer_ids, dir);
        match view.filter_state() {
            FilterState::Neither => FilterVariants::Neither(iter),
            FilterState::Both => FilterVariants::Both(iter.filter(move |e| {
                let gs = view.core_graph();
                view.filter_edge(gs.core_edge(Either::Right(*e), e.dir()).as_ref())
                    && view.filter_node(gs.core_node(e.remote()).as_ref())
            })),
            FilterState::Nodes => FilterVariants::Nodes(iter.filter(move |e| {
                let gs = view.core_graph();
                view.filter_node(gs.core_node(e.remote()).as_ref())
            })),
            FilterState::Edges | FilterState::BothIndependent | FilterState::Window => {
                FilterVariants::Edges(iter.filter(move |e| {
                    let gs = view.core_graph();
                    view.filter_edge(gs.core_edge(Either::Right(*e), e.dir()).as_ref())
                }))
            }
        }
    }

    /// Applies only the internal filters, no windowing, used for implementing time semantics
    fn internal_filtered_edges_iter<G: GraphView + 'a>(
        self,
        view: &'a G,
        layer_ids: &'a LayerIds,
        dir: Direction,
    ) -> impl Iterator<Item = EdgeRef> + 'a {
        let iter = self.edges_iter(layer_ids, dir);
        match view.filter_state() {
            FilterState::Neither | FilterState::Window => Either::Left(iter),
            FilterState::Both
            | FilterState::BothIndependent
            | FilterState::Nodes
            | FilterState::Edges => Either::Right(iter.filter(move |e| {
                let gs = view.core_graph();
                view.filter_edge_inner(gs.core_edge(Either::Right(*e), e.dir()).as_ref())
            })),
        }
    }

    fn filtered_neighbours_iter<G: GraphView + 'a>(
        self,
        view: &'a G,
        layer_ids: &'a LayerIds,
        dir: Direction,
    ) -> impl Iterator<Item = VID> + 'a {
        self.filtered_edges_iter(view, layer_ids, dir)
            .map(|e| e.remote())
            .dedup()
    }

    /// `node`'s values for `prop_id` in each layer of `view` that holds it.
    fn filtered_tprops<G: GraphView + 'a>(
        self,
        view: &'a G,
        prop_id: usize,
    ) -> impl Iterator<Item = storage::NodeTProps<'a>> + Send + Sync + 'a {
        self.t_prop_iter_layers(WithStatic(view.layer_ids()), prop_id)
            .filter(move |(layer_id, _)| view.node_layer_has_temporal_prop(*layer_id, prop_id))
            .map(|(_, prop)| prop)
    }
}

impl<
        'a,
        T: NodeRefOps<
            'a,
            Additions = storage::NodePropAdditions<'a>,
            EdgeAdditions = storage::NodeEdgeAdditions<'a>,
            Deletions = storage::NodeDeletions<'a>,
            TProps = storage::NodeTProps<'a>,
        >,
    > FilteredNodeStorageOps<'a> for T
{
}
