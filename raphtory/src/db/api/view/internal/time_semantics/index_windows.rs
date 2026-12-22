//! Windows from the time index's primitives, one answer per time semantics: the index only
//! answers which rows have an update of a stream in a range or before a time, and which edges
//! their own updates leave live (`storage::api::time_index`). Each semantics picks its answer
//! in its [`NodeTimeSemanticsWindowOps::node_index_rows_window`] and
//! [`EdgeTimeSemanticsWindowOps::edge_index_rows_window`]; the functions here are what they
//! build it from.
//!
//! In a window `[s, e)`, with `a` the start of the timestamp after `s`'s (a persistent window
//! folds the updates at its start's timestamp into the state at its start):
//!
//! - event node: a property update or an edge-log event in `[s, e)`;
//! - persistent node: a property update before `e`, an edge-log event in `[a, e)`, or a live
//!   edge at `a`;
//! - event edge: an addition or deletion in `[s, e)`;
//! - persistent edge: an addition or deletion in `[a, e)`, or live at `a`.
//!
//! Node properties are read from the static layer and the selected layers, edge histories from
//! the selected layers; `LayerIds::All` selects every layer but the static one.
//!
//! [`NodeTimeSemanticsWindowOps::node_index_rows_window`]: super::time_semantics_ops::NodeTimeSemanticsWindowOps::node_index_rows_window
//! [`EdgeTimeSemanticsWindowOps::edge_index_rows_window`]: super::time_semantics_ops::EdgeTimeSemanticsWindowOps::edge_index_rows_window

use super::time_semantics_ops::{EdgeTimeSemanticsOps, NodeTimeSemanticsOps};
use crate::db::{
    api::view::internal::{EdgeList, FilterOps, NodeList},
    graph::views::layer_graph::LayeredGraph,
};
use either::Either;
use raphtory_api::core::{
    entities::{edges::edge_ref::Dir, LayerIds, EID, VID},
    storage::{
        segmented_bitset::SegmentedBitset,
        timeindex::{AsTime, EventTime},
    },
};
use raphtory_storage::{
    core_ops::CoreGraphOps,
    graph::{edges::edge_storage_ops::EdgeStorageOps, graph::GraphStorage},
};
use std::ops::Range;
use storage::{
    api::{
        nodes::NodeEntryOps,
        time_index::{
            EdgeIndexRows, EdgeUpdates, NodeIndexRows, NodeStream, RowQuery, WindowBitmaps,
            WindowRows,
        },
    },
    generic_time_ops::LayerIter,
};

/// The nodes of `candidates` in `own` that `semantics` keep: the `sure` ones, and the `maybe`
/// ones `semantics` find valid over the unfiltered graph in `layers`. Only the `maybe` nodes in
/// `own` are checked.
pub(super) fn verified_nodes(
    semantics: &(impl NodeTimeSemanticsOps + Sync),
    core: &GraphStorage,
    layers: &LayerIds,
    own: &NodeList,
    mut candidates: WindowBitmaps,
) -> SegmentedBitset {
    own.narrow(&mut candidates, core);
    // the view's own filters run later, and only on the rows a count or listing visits
    let scan = LayeredGraph::new(core.clone(), layers.clone());
    candidates.verified(|vid| {
        let node = scan.core_node(VID(vid));
        scan.filter_node(node.as_ref()) && semantics.node_valid(node.as_ref(), &scan)
    })
}

/// As [`verified_nodes`], for edges: a `maybe` edge is kept when `semantics` include it in one
/// of `layers`.
pub(super) fn verified_edges(
    semantics: &(impl EdgeTimeSemanticsOps + Sync),
    core: &GraphStorage,
    layers: &LayerIds,
    own: &EdgeList,
    mut candidates: WindowBitmaps,
) -> SegmentedBitset {
    own.narrow(&mut candidates, core);
    let scan = LayeredGraph::new(core.clone(), layers.clone());
    candidates.verified(|eid| {
        let edge = scan.core_edge(Either::Left(EID(eid)), Dir::Out);
        let edge = edge.as_ref();
        scan.filter_edge(edge)
            && edge
                .layer_ids_iter(layers)
                .any(|layer| semantics.include_edge(edge, &scan, layer))
    })
}

/// The nodes over `layers` in `window` by the rows `rows` gives per segment; none in an empty
/// window, `None` when the index does not answer over `layers`.
pub(super) fn index_nodes(
    core: &GraphStorage,
    layers: &LayerIds,
    window: Range<EventTime>,
    rows: impl Fn(&dyn NodeIndexRows, Range<EventTime>) -> WindowRows + Send + Sync,
) -> Option<WindowBitmaps> {
    if !core.time_index_answers(layers) {
        return None;
    }
    if window.start >= window.end {
        return Some(WindowBitmaps::empty(core.node_stride()));
    }
    Some(core.node_index_rows(|segment| rows(segment, window.clone()).settled()))
}

/// As [`index_nodes`], for edges.
pub(super) fn index_edges(
    core: &GraphStorage,
    layers: &LayerIds,
    window: Range<EventTime>,
    rows: impl Fn(&dyn EdgeIndexRows, Range<EventTime>) -> WindowRows + Send + Sync,
) -> Option<WindowBitmaps> {
    if !core.time_index_answers(layers) {
        return None;
    }
    if window.start >= window.end {
        return Some(WindowBitmaps::empty(core.edge_stride()));
    }
    Some(core.edge_index_rows(|segment| rows(segment, window.clone()).settled()))
}

/// The first time after every update at `start`'s timestamp.
pub(super) fn after(start: EventTime) -> EventTime {
    EventTime::start(start.t().saturating_add(1)).max(start)
}

/// The nodes with a property update in `query`, in the static layer and the ones `layers`
/// selects: nodes added without a layer are in every layer's view.
pub(super) fn node_props(
    segment: &dyn NodeIndexRows,
    layers: &LayerIds,
    query: &RowQuery,
) -> WindowRows {
    let mut rows = WindowRows::default();
    for layer in LayerIter::WithStatic(layers).into_iter(segment.num_layers()) {
        rows |= segment.node_rows(NodeStream::Props, layer, query);
    }
    rows
}

/// The nodes with an edge-log event, an edge addition or deletion, in `query` in the layers
/// `layers` selects.
pub(super) fn node_edge_events(
    segment: &dyn NodeIndexRows,
    layers: &LayerIds,
    query: &RowQuery,
) -> WindowRows {
    let mut rows = WindowRows::default();
    for layer in LayerIter::LayerRef(layers).into_iter(segment.num_layers()) {
        rows |= segment.node_rows(NodeStream::EdgeAdditions, layer, query);
        rows |= segment.node_rows(NodeStream::EdgeDeletions, layer, query);
    }
    rows
}

/// The nodes with a live edge at `t` in the layers `layers` selects. A node with an edge added
/// and none deleted before `t` has one. With both, which edge each event is of decides, which
/// only the edge log holds: those nodes are left to the check.
pub(super) fn node_live(
    segment: &dyn NodeIndexRows,
    layers: &LayerIds,
    t: EventTime,
) -> WindowRows {
    let before = RowQuery::Before(t);
    let mut rows = WindowRows::default();
    for layer in LayerIter::LayerRef(layers).into_iter(segment.num_layers()) {
        let added = segment.node_rows(NodeStream::EdgeAdditions, layer, &before);
        let deleted = segment.node_rows(NodeStream::EdgeDeletions, layer, &before);
        let sure = &added.sure - &deleted.any();
        let maybe = added.any() - &sure;
        rows |= WindowRows { sure, maybe };
    }
    rows
}

/// The edges with an addition or deletion in `query` in the layers `layers` selects.
pub(super) fn edge_updates(
    segment: &dyn EdgeIndexRows,
    layers: &LayerIds,
    query: &RowQuery,
) -> WindowRows {
    let mut rows = WindowRows::default();
    for layer in LayerIter::LayerRef(layers).into_iter(segment.num_layers()) {
        rows |= segment.edge_rows(EdgeUpdates::Any, layer, query);
    }
    rows
}

/// The edges live at `t` in the layers `layers` selects.
pub(super) fn edges_live(
    segment: &dyn EdgeIndexRows,
    layers: &LayerIds,
    t: EventTime,
) -> WindowRows {
    let mut rows = WindowRows::default();
    for layer in LayerIter::LayerRef(layers).into_iter(segment.num_layers()) {
        rows |= segment.edges_live(layer, t);
    }
    rows
}
