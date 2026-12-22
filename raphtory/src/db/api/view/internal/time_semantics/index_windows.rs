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

use raphtory_api::core::{
    entities::{properties::meta::STATIC_GRAPH_LAYER_ID, LayerId, LayerIds},
    storage::timeindex::{AsTime, EventTime},
};
use raphtory_storage::graph::graph::GraphStorage;
use std::{iter, ops::Range, slice};
use storage::api::time_index::{
    EdgeIndexRows, EdgeUpdates, NodeIndexRows, NodeStream, RowQuery, WindowBitmaps, WindowRows,
};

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

/// The layers `layers` selects of a segment of `num_layers` layers: every one but the static
/// layer for `All`.
fn layer_iter(layers: &LayerIds, num_layers: usize) -> impl Iterator<Item = LayerId> + '_ {
    let (all, listed): (Range<usize>, &[LayerId]) = match layers {
        LayerIds::None => (0..0, &[]),
        LayerIds::All => (1..num_layers, &[]),
        LayerIds::One(id) => (0..0, slice::from_ref(id)),
        LayerIds::Multiple(ids) => (0..0, &ids.0),
    };
    all.map(LayerId).chain(listed.iter().copied())
}

/// The nodes with a property update in `query`, in the static layer and the ones `layers`
/// selects: nodes added without a layer are in every layer's view.
pub(super) fn node_props(
    segment: &dyn NodeIndexRows,
    layers: &LayerIds,
    query: &RowQuery,
) -> WindowRows {
    let mut rows = WindowRows::default();
    let selected = layer_iter(layers, segment.num_layers());
    let static_and_selected = iter::once(STATIC_GRAPH_LAYER_ID)
        .chain(selected.filter(|layer| *layer != STATIC_GRAPH_LAYER_ID));
    for layer in static_and_selected {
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
    for layer in layer_iter(layers, segment.num_layers()) {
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
    for layer in layer_iter(layers, segment.num_layers()) {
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
    for layer in layer_iter(layers, segment.num_layers()) {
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
    for layer in layer_iter(layers, segment.num_layers()) {
        rows |= segment.edges_live(layer, t);
    }
    rows
}
