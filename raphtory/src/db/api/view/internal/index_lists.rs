//! A view's nodes and edges from the time index, taken where they are used: the view's time
//! semantics and its layers pick the rows, so every view over a window — a filter, a subgraph,
//! a layer subset — narrows the index's answer instead of scanning (docs/view-index-plan.md).

use crate::db::{
    api::{
        state::Index,
        view::internal::{
            EdgeList, EdgeTimeSemanticsOps, FilterOps, GraphView, IndexIds, NodeList,
            NodeTimeSemanticsOps, TimeSemantics,
        },
    },
    graph::views::layer_graph::LayeredGraph,
};
use either::Either;
use raphtory_api::core::entities::{edges::edge_ref::Dir, EID, VID};
use raphtory_storage::{core_ops::CoreGraphOps, graph::edges::edge_storage_ops::EdgeStorageOps};
use storage::api::nodes::NodeEntryOps;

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
        let semantics = self.edge_time_semantics();
        if matches!(semantics, TimeSemantics::Base(_))
            || !self.core_graph().time_index_answers(self.layer_ids())
        {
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
    /// its rows; otherwise the index's `maybe` nodes are checked by the view's time semantics
    /// over the unfiltered graph in the view's layers.
    fn index_node_list(&self) -> Option<(NodeList, bool)> {
        let layers = self.layer_ids();
        let (ids, exact) = match self.cached_rows(layers, IndexIds::Nodes) {
            Some(rows) => (rows, true),
            None => {
                let plan = self.index_plan()?;
                let semantics = self.node_time_semantics();
                let core = self.core_graph();
                let candidates = semantics.node_index_rows(core, layers)?;
                // the filters beneath run later, and only on the rows a count or listing
                // visits, never on every row of an unindexed part
                let scan = LayeredGraph::new(core.clone(), layers.clone());
                let ids = candidates.verified(|vid| {
                    let node = scan.core_node(VID(vid));
                    scan.filter_node(node.as_ref()) && semantics.node_valid(node.as_ref(), &scan)
                });
                (ids, plan.exact)
            }
        };
        let list = NodeList::List {
            elems: Index::from_segmented(ids, exact),
        };
        Some((
            list.intersection(&self.node_list(), self.core_graph()),
            exact,
        ))
    }

    /// As [`Self::index_node_list`], for edges: a `maybe` edge is the view's when its time
    /// semantics include it in one of the view's layers.
    fn index_edge_list(&self) -> Option<(EdgeList, bool)> {
        let layers = self.layer_ids();
        let (ids, exact) = match self.cached_rows(layers, IndexIds::Edges) {
            Some(rows) => (rows, true),
            None => {
                let plan = self.index_plan()?;
                let semantics = self.edge_time_semantics();
                let core = self.core_graph();
                let candidates = semantics.edge_index_rows(core, layers)?;
                let scan = LayeredGraph::new(core.clone(), layers.clone());
                let ids = candidates.verified(|eid| {
                    let edge = scan.core_edge(Either::Left(EID(eid)), Dir::Out);
                    let edge = edge.as_ref();
                    scan.filter_edge(edge)
                        && edge
                            .layer_ids_iter(layers)
                            .any(|layer| semantics.include_edge(edge, &scan, layer))
                });
                (ids, plan.exact)
            }
        };
        let list = EdgeList::List {
            elems: Index::from_segmented(ids, exact),
        };
        Some((
            list.intersection(&self.edge_list(), self.core_graph()),
            exact,
        ))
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
