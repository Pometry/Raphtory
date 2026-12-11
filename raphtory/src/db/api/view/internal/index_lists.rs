//! A view's nodes and edges from the time index, taken where they are used: the view's time
//! semantics and its layers pick the rows, so every view over a window — a filter, a subgraph,
//! a layer subset — narrows the index's answer instead of scanning (docs/view-index-plan.md).

use crate::{
    core::entities::LayerIds,
    db::{
        api::{
            state::Index,
            view::internal::{
                EdgeList, FilterOps, GraphView, IndexIds, NodeList, TimeRanges, TimeSemantics,
            },
        },
        graph::views::{
            deletion_graph::PersistentGraph, layer_graph::LayeredGraph, window_graph::WindowedGraph,
        },
    },
};
use either::Either;
use raphtory_api::core::{
    entities::{edges::edge_ref::Dir, EID, VID},
    storage::segmented_bitset::SegmentedBitset,
};
use raphtory_storage::core_ops::CoreGraphOps;
use storage::api::{nodes::NodeEntryOps, time_index::WindowBitmaps};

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
        // hiding a deletion can keep an edge alive past it, so the view could hold rows the
        // unfiltered window does not
        if semantics.is_persistent() && self.internal_exploded_edge_filtered() {
            return None;
        }
        let exact = !(self.internal_nodes_filtered()
            || self.internal_edge_filtered()
            || self.internal_edge_layer_filtered()
            || self.internal_exploded_edge_filtered());
        Some(IndexPlan { exact })
    }

    /// The view's nodes from the time index, narrowed by its own list, and whether they are
    /// exactly its nodes; `None` when the index does not answer.
    fn index_node_list(&self) -> Option<(NodeList, bool)> {
        let (ids, exact) = rows(self, IndexIds::Nodes)?;
        let list = NodeList::List {
            elems: Index::from_segmented(ids, exact),
        };
        Some((
            list.intersection(&self.node_list(), self.core_graph()),
            exact,
        ))
    }

    /// As [`Self::index_node_list`], for edges.
    fn index_edge_list(&self) -> Option<(EdgeList, bool)> {
        let (ids, exact) = rows(self, IndexIds::Edges)?;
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

/// The rows a cached view keeps, exactly the view's; else [`verified_rows`].
fn rows<G: GraphView>(view: &G, ids: IndexIds) -> Option<(SegmentedBitset, bool)> {
    match view.cached_rows(view.layer_ids(), ids) {
        Some(rows) => Some((rows, true)),
        None => verified_rows(view, ids),
    }
}

/// The view's rows from the time index, `maybe` rows checked against the unfiltered graph in
/// the same time and layers, and whether they are exactly the view's.
fn verified_rows<G: GraphView>(view: &G, ids: IndexIds) -> Option<(SegmentedBitset, bool)> {
    let plan = view.index_plan()?;
    let semantics = view.edge_time_semantics();
    let core = view.core_graph();
    let layers = view.layer_ids();
    let candidates = semantics.index_rows(core, layers, ids)?;
    // the filters beneath run later, and only on the rows a count or listing visits, never
    // on every row of an unindexed part
    let base = core.clone();
    let ranges = view.view_ranges();
    let verified = match semantics.is_persistent() {
        true => verify(
            &PersistentGraph::from(base),
            ranges,
            layers,
            candidates,
            ids,
        ),
        false => verify(&base, ranges, layers, candidates, ids),
    };
    Some((verified, plan.exact))
}

/// `sure`, plus the ids of `maybe` that `base` within `ranges` over `layers` shows.
fn verify<B: GraphView>(
    base: &B,
    ranges: TimeRanges,
    layers: &LayerIds,
    candidates: WindowBitmaps,
    ids: IndexIds,
) -> SegmentedBitset {
    let scan = LayeredGraph::new(WindowedGraph::from_ranges(base, ranges), layers.clone());
    match ids {
        IndexIds::Nodes => {
            candidates.verified(|vid| scan.filter_node(scan.core_node(VID(vid)).as_ref()))
        }
        IndexIds::Edges => candidates.verified(|eid| {
            scan.filter_edge(scan.core_edge(Either::Left(EID(eid)), Dir::Out).as_ref())
        }),
    }
}
