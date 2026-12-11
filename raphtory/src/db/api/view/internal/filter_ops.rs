use crate::db::api::view::internal::{
    EdgeTimeSemanticsOps, GraphView, IndexListOps, NodeTimeSemanticsOps,
};
use either::Either;
use iter_enum::{
    DoubleEndedIterator, ExactSizeIterator, FusedIterator, IndexedParallelIterator, Iterator,
    ParallelIterator,
};
use raphtory_api::core::{
    entities::{properties::meta::STATIC_GRAPH_LAYER_ID, LayerId, LayerIds, ELID},
    storage::timeindex::{EventTime, TimeIndexOps},
};
use raphtory_storage::graph::{
    edges::{edge_ref::EdgeEntryRef, edge_storage_ops::EdgeStorageOps},
    nodes::node_ref::NodeStorageRef,
};
use storage::api::nodes::{NodeEntryOps, NodeRefOps};

#[derive(Debug, PartialEq, Eq)]
pub enum FilterState {
    Neither,
    Window,
    Both,
    BothIndependent,
    Nodes,
    Edges,
}

#[derive(
    Iterator,
    DoubleEndedIterator,
    ExactSizeIterator,
    FusedIterator,
    ParallelIterator,
    IndexedParallelIterator,
)]
pub enum FilterVariants<Neither, Nodes, Edges, Both> {
    Neither(Neither),
    Nodes(Nodes),
    Edges(Edges),
    Both(Both),
}

use crate::db::api::view::internal::list_ops::NodeList;

pub trait FilterOps {
    fn filter_node(&self, node: NodeStorageRef) -> bool;
    fn filter_state(&self) -> FilterState;
    fn node_and_edge_filters_independent(&self) -> bool;

    fn filtered(&self) -> bool;

    fn filtered_excluding_layers(&self) -> bool;

    /// Whether a node list with the given exactness can be used without
    /// re-checking each node against the view's filters.
    fn list_trusted(&self, exact: bool) -> bool;

    fn node_list_trusted(&self) -> bool;

    /// The node list together with whether it can be used without re-checking
    /// each node against the view's filters. An exact list is only trusted on
    /// plain views: any window or layer restriction requires re-verification.
    fn trusted_node_list(&self) -> (NodeList, bool);

    fn filter_edge(&self, edge: EdgeEntryRef) -> bool;

    /// [`filter_edge`](FilterOps::filter_edge) without checking the edge's endpoints against the
    /// node filter.
    fn filter_edge_except_nodes(&self, edge: EdgeEntryRef) -> bool;

    fn filter_edge_layer(&self, edge: EdgeEntryRef, layer: LayerId) -> bool;

    fn filter_exploded_edge(&self, eid: ELID, t: EventTime) -> bool;

    fn edge_list_trusted(&self) -> bool;

    fn exploded_filter_independent(&self) -> bool;
    fn filter_edge_from_nodes(&self, edge: EdgeEntryRef) -> bool;
}

/// Implements all the filtering except for time semantics as it is used to define the time semantics
pub trait InnerFilterOps {
    fn filter_node_inner(&self, node: NodeStorageRef) -> bool;

    fn filtered_inner(&self) -> bool;

    fn filter_edge_inner(&self, edge: EdgeEntryRef) -> bool;

    /// handles edge and edge layer filter (not exploded edge filter or windows)
    fn filter_edge_layer_inner(&self, edge: EdgeEntryRef, layer: LayerId) -> bool;

    fn filter_exploded_edge_inner(&self, eid: ELID, t: EventTime) -> bool;

    fn is_layer_filtered(&self) -> bool;
}

impl<G: GraphView> InnerFilterOps for G {
    fn filter_node_inner(&self, node: NodeStorageRef) -> bool {
        self.internal_filter_node(node, self.layer_ids())
    }

    fn filtered_inner(&self) -> bool {
        self.internal_nodes_filtered()
            || self.internal_edge_filtered()
            || self.internal_edge_layer_filtered()
            || self.internal_exploded_edge_filtered()
    }

    fn filter_edge_inner(&self, edge: EdgeEntryRef) -> bool {
        self.internal_filter_edge(edge, self.layer_ids())
            && (self.edge_filter_includes_edge_layer_filter()
                || edge
                    .layer_ids_iter(self.layer_ids())
                    .any(|layer_id| self.internal_filter_edge_layer(edge, layer_id)))
            && filter_edge_from_exploded_filter(self, edge)
            && self.filter_edge_from_nodes(edge)
    }

    fn filter_edge_layer_inner(&self, edge: EdgeEntryRef, layer: LayerId) -> bool {
        self.layer_ids().contains(&layer)
            && self.internal_filter_edge_layer(edge, layer)
            && (self.edge_layer_filter_includes_edge_filter()
                || self.internal_filter_edge(edge, self.layer_ids()))
            && filter_edge_from_exploded_filter(self, edge)
            && self.filter_edge_from_nodes(edge)
    }

    fn filter_exploded_edge_inner(&self, eid: ELID, t: EventTime) -> bool {
        self.layer_ids().contains(&eid.layer())
            && self.internal_filter_exploded_edge(eid, t, self.layer_ids())
            && (self.exploded_filter_independent() || {
                let edge = self.core_edge(Either::Left(eid.eid()), eid.dir());
                (self.exploded_edge_filter_includes_edge_layer_filter()
                    || self.internal_filter_edge_layer(edge.as_ref(), eid.layer()))
                    && (self.exploded_edge_filter_includes_edge_filter()
                        || self.internal_filter_edge(edge.as_ref(), self.layer_ids()))
                    && self.filter_edge_from_nodes(edge.as_ref())
            })
    }

    #[inline]
    fn is_layer_filtered(&self) -> bool {
        !matches!(self.layer_ids(), LayerIds::All)
    }
}

impl<G: GraphView> FilterOps for G {
    #[inline]
    fn filter_node(&self, node: NodeStorageRef) -> bool {
        if self.is_layer_filtered() {
            // layers need filtering
            if node.node_additions(STATIC_GRAPH_LAYER_ID).is_empty()
                && !node.has_any_layer(self.layer_ids())
            {
                return false;
            }
        }

        // call this to optimise the cached view of a windowed graph
        if !self.internal_filter_node(node, self.layer_ids()) {
            return false;
        }

        if ((self.window_filtered() && !self.node_filter_includes_window_filter())
            || (self.internal_nodes_filtered()
                && (!self.edge_filter_includes_node_filter()
                    || !self.edge_layer_filter_includes_node_filter()
                    || !self.exploded_edge_filter_includes_node_filter()))
            || (self.internal_edge_filtered() && !self.node_filter_includes_edge_filter())
            || (self.internal_edge_layer_filtered()
                && !self.node_filter_includes_edge_layer_filter())
            || (self.internal_exploded_edge_filtered()
                && !self.node_filter_includes_exploded_edge_filter()))
            && !self.node_time_semantics().node_valid(node, self)
        {
            return false;
        }

        true
    }

    #[inline]
    /// Summary of explicitly defined internal filters
    /// (this does not include windowing and layering which are handled separately)
    fn filter_state(&self) -> FilterState {
        match (
            self.window_filtered(),
            self.internal_nodes_filtered(),
            self.internal_edge_filtered()
                || self.internal_edge_layer_filtered()
                || self.internal_exploded_edge_filtered(),
        ) {
            (false, false, false) => FilterState::Neither,
            (true, false, false) => FilterState::Window, // window filtering only can sometimes be pushed down
            (false, true, false) => FilterState::Nodes,
            (false, false, true) => FilterState::Edges,
            (_, true, true) | (true, false, true) | (true, true, false) => {
                if self.node_and_edge_filters_independent() {
                    FilterState::BothIndependent
                } else {
                    FilterState::Both
                }
            }
        }
    }

    fn node_and_edge_filters_independent(&self) -> bool {
        self.edge_filter_includes_node_filter()
            && self.edge_layer_filter_includes_node_filter()
            && self.exploded_edge_filter_includes_node_filter()
            && self.node_filter_includes_edge_filter()
            && self.node_filter_includes_edge_layer_filter()
            && self.node_filter_includes_exploded_edge_filter()
    }

    #[inline]
    /// Checks if the graph has any kind of filter applied (includes window and layer filters)
    fn filtered(&self) -> bool {
        self.internal_nodes_filtered()
            || self.internal_edge_filtered()
            || self.internal_edge_layer_filtered()
            || self.internal_exploded_edge_filtered()
            || self.is_layer_filtered()
            || self.window_filtered()
    }

    #[inline]
    /// Checks if the graph has any kind of filter applied (includes window but not layer filters)
    fn filtered_excluding_layers(&self) -> bool {
        self.internal_nodes_filtered()
            || self.internal_edge_filtered()
            || self.internal_edge_layer_filtered()
            || self.internal_exploded_edge_filtered()
            || self.window_filtered()
    }

    #[inline]
    fn list_trusted(&self, exact: bool) -> bool {
        (self.internal_node_list_trusted()
            || (exact && !self.window_filtered() && !self.is_layer_filtered()))
            && self.node_filter_includes_edge_filter()
            && self.node_filter_includes_edge_layer_filter()
            && self.node_filter_includes_exploded_edge_filter()
    }

    /// Whether the list a listing visits ([`IndexListOps::view_node_list`]) is exactly the
    /// view's nodes.
    #[inline]
    fn node_list_trusted(&self) -> bool {
        self.list_trusted(false) || self.index_plan().is_some_and(|plan| plan.exact)
    }

    fn trusted_node_list(&self) -> (NodeList, bool) {
        if let Some((list, exact)) = self.index_node_list() {
            let trusted = exact || self.list_trusted(list.dynamically_trusted());
            return (list, trusted);
        }
        let list = self.node_list();
        let trusted = self.list_trusted(list.dynamically_trusted());
        (list, trusted)
    }

    #[inline]
    fn filter_edge(&self, edge: EdgeEntryRef) -> bool {
        edge_in_layers(self, edge)
            && (!self.internal_nodes_filtered() || self.filter_edge_from_nodes(edge))
            && edge_has_visible_history(self, edge)
    }

    #[inline]
    fn filter_edge_except_nodes(&self, edge: EdgeEntryRef) -> bool {
        edge_in_layers(self, edge) && edge_has_visible_history(self, edge)
    }

    fn filter_edge_layer(&self, edge: EdgeEntryRef, layer: LayerId) -> bool {
        self.internal_filter_edge_layer(edge, layer)
            && (self.edge_layer_filter_includes_edge_filter()
                || self.internal_filter_edge(edge, self.layer_ids()))
            && self.filter_edge_from_nodes(edge)
            && self.edge_time_semantics().include_edge(edge, self, layer)
    }

    fn filter_exploded_edge(&self, eid: ELID, t: EventTime) -> bool {
        self.edge_time_semantics()
            .include_exploded_edge(eid, t, self)
    }

    fn edge_list_trusted(&self) -> bool {
        self.internal_edge_list_trusted() && self.node_and_edge_filters_independent()
    }

    fn exploded_filter_independent(&self) -> bool {
        self.exploded_edge_filter_includes_node_filter()
            && self.exploded_edge_filter_includes_edge_filter()
            && self.exploded_edge_filter_includes_edge_layer_filter()
    }

    fn filter_edge_from_nodes(&self, edge: EdgeEntryRef) -> bool {
        self.exploded_edge_filter_includes_node_filter()
            || self.edge_layer_filter_includes_node_filter()
            || self.edge_filter_includes_node_filter()
            || (self.internal_filter_node(self.core_node(edge.src()).as_ref(), self.layer_ids())
                && self.internal_filter_node(self.core_node(edge.dst()).as_ref(), self.layer_ids()))
    }
}

/// The view's own edge filter, and the edge being in one of its layers.
#[inline]
fn edge_in_layers<G: GraphView>(view: &G, edge: EdgeEntryRef) -> bool {
    // we need to call this to optimise the cached view
    view.internal_filter_edge(edge, view.layer_ids()) && edge.has_layer(view.layer_ids())
}

/// Whether any of the edge's layers survives the view's window and its layer and exploded filters.
#[inline]
fn edge_has_visible_history<G: GraphView>(view: &G, edge: EdgeEntryRef) -> bool {
    if (view.window_filtered() && !view.edge_filter_includes_window_filter())
        || (view.internal_edge_layer_filtered() && !view.edge_filter_includes_edge_layer_filter())
        || (view.internal_exploded_edge_filtered()
            && !view.edge_filter_includes_exploded_edge_filter())
    {
        let time_semantics = view.edge_time_semantics();
        return edge.layer_ids_iter(view.layer_ids()).any(|layer_id| {
            view.internal_filter_edge_layer(edge, layer_id)
                && time_semantics.include_edge(edge, view, layer_id)
        });
    }
    true
}

fn filter_edge_from_exploded_filter<G: GraphView>(view: &G, edge: EdgeEntryRef) -> bool {
    view.edge_filter_includes_exploded_edge_filter()
        || view.edge_layer_filter_includes_exploded_edge_filter()
        || {
            let time_semantics = view.edge_time_semantics();
            let eid = edge.eid();
            edge.additions_iter(view.layer_ids())
                .any(|(layer, additions)| {
                    let elid = eid.into_layer_addition(layer, edge.dir());
                    additions.iter().any(|t| {
                        time_semantics
                            .handle_edge_update_filter(t, elid, view)
                            .is_some()
                    })
                })
                || edge
                    .deletions_iter(view.layer_ids())
                    .any(|(layer, deletions)| {
                        let elid = eid.into_layer_deletion(layer, edge.dir());
                        deletions.iter().any(|t| {
                            time_semantics
                                .handle_edge_update_filter(t, elid, view)
                                .is_some()
                        })
                    })
        }
}
