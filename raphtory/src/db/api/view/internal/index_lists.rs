//! A view's nodes and edges from the time index, taken where they are used: the view's time
//! semantics and its layers pick the rows, so every view over a window — a filter, a subgraph,
//! a layer subset — narrows the index's answer instead of scanning (docs/view-index-plan.md).

use crate::db::api::{
    state::Index,
    view::internal::{
        EdgeList, EdgeTimeSemanticsOps, GraphView, IndexIds, NodeList, NodeTimeSemanticsOps,
    },
};

/// The time index answers a view.
#[derive(Clone, Copy, Debug)]
pub struct IndexPlan {
    /// Only time and layers filter the view, so the answer is exactly its rows; otherwise it is
    /// a domain, and the view's own filters still run on each row.
    pub exact: bool,
}

pub trait IndexListOps: GraphView {
    /// Whether the time index answers this view, without asking it: the view bounds time, the
    /// index answers its layers, and no filter beneath could add rows to the window.
    fn index_plan(&self) -> Option<IndexPlan> {
        // a view whose filters already hold the window (a cached view) lists its own rows
        if self.node_filter_includes_window_filter() && self.edge_filter_includes_window_filter() {
            return None;
        }

        if !self.window_filtered() || !self.core_graph().time_index_answers(self.layer_ids()) {
            return None;
        }
        // an exploded filter never hides a deletion, it only turns hidden additions into
        // deletions, so a filtered view's rows stay within the unfiltered window's
        let exact = !(self.internal_nodes_filtered()
            || self.internal_edge_filtered()
            || self.internal_edge_layer_filtered()
            || self.internal_exploded_edge_filtered());
        Some(IndexPlan { exact })
    }

    /// The view's nodes from the time index, narrowed by its own list, and whether they are
    /// exactly its nodes; `None` when the index does not answer. A cached view keeps exactly
    /// its rows; otherwise the index's `maybe` nodes in the view's own list are checked by the
    /// view's time semantics over the unfiltered graph in the view's layers.
    fn index_node_list(&self) -> Option<(NodeList, bool)> {
        let layers = self.layer_ids();
        let core = self.core_graph();
        let own = self.node_list();
        if let Some(rows) = self.cached_rows(layers, IndexIds::Nodes) {
            let list = NodeList::from(Index::from_segmented(rows, true));
            return Some((list.intersection(&own, core), true));
        }
        let plan = self.index_plan()?;
        let ids = self
            .node_time_semantics()
            .node_index_rows(core, layers, &own)?;
        let elems = Index::from_segmented(ids, plan.exact);
        Some((NodeList::from(elems), plan.exact))
    }

    /// As [`Self::index_node_list`], for edges: a `maybe` edge is the view's when its time
    /// semantics include it in one of the view's layers.
    fn index_edge_list(&self) -> Option<(EdgeList, bool)> {
        let layers = self.layer_ids();
        let core = self.core_graph();
        let own = self.edge_list();
        if let Some(rows) = self.cached_rows(layers, IndexIds::Edges) {
            let list = EdgeList::from(Index::from_segmented(rows, true));
            return Some((list.intersection(&own, core), true));
        }
        let plan = self.index_plan()?;
        let ids = self
            .edge_time_semantics()
            .edge_index_rows(core, layers, &own)?;
        let elems = Index::from_segmented(ids, plan.exact);
        Some((EdgeList::from(elems), plan.exact))
    }

    /// The nodes to visit: the time index's when it answers, the view's own list otherwise.
    fn view_node_list(&self) -> NodeList {
        match self.index_node_list() {
            Some((list, _)) => list,
            None => self.node_list(),
        }
    }

    /// As [`Self::view_node_list`], for edges.
    fn view_edge_list(&self) -> EdgeList {
        match self.index_edge_list() {
            Some((list, _)) => list,
            None => self.edge_list(),
        }
    }
}

impl<G: GraphView> IndexListOps for G {}
