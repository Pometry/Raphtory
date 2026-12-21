//! Event and persistent windows from the time index's primitives. The semantics live here: the
//! index only answers which rows have an update of a stream in a range or before a time, and
//! which edges their own updates leave live (`storage::api::time_index`).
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

use raphtory_api::core::{
    entities::{properties::meta::STATIC_GRAPH_LAYER_ID, LayerId, LayerIds},
    storage::timeindex::{AsTime, EventTime},
};
use raphtory_storage::graph::graph::GraphStorage;
use std::ops::Range;
use storage::api::time_index::{
    EdgeIndexRows, EdgeUpdates, NodeIndexRows, NodeStream, RowQuery, WindowBitmaps, WindowRows,
};

/// The nodes over `layers` in `window`, by persistent semantics or by event semantics; none in
/// an empty window.
pub fn window_nodes(
    core: &GraphStorage,
    persistent: bool,
    layers: &LayerIds,
    window: Range<EventTime>,
) -> WindowBitmaps {
    core.node_index_rows(|segment| node_rows(segment, persistent, layers, &window))
}

/// The edges over `layers` in `window`, by persistent semantics or by event semantics; none in
/// an empty window.
pub fn window_edges(
    core: &GraphStorage,
    persistent: bool,
    layers: &LayerIds,
    window: Range<EventTime>,
) -> WindowBitmaps {
    core.edge_index_rows(|segment| edge_rows(segment, persistent, layers, &window))
}

/// The first time after every update at `start`'s timestamp.
fn after(start: EventTime) -> EventTime {
    EventTime::start(start.t().saturating_add(1)).max(start)
}

/// The selected layers of a segment of `num_layers` layers: every one but the static layer for
/// `All`.
fn selected(layers: &LayerIds, num_layers: usize) -> Vec<LayerId> {
    match layers {
        LayerIds::None => vec![],
        LayerIds::All => (1..num_layers).map(LayerId).collect(),
        LayerIds::One(id) => vec![*id],
        LayerIds::Multiple(ids) => ids.iter().collect(),
    }
}

fn node_rows(
    segment: &dyn NodeIndexRows,
    persistent: bool,
    layers: &LayerIds,
    window: &Range<EventTime>,
) -> WindowRows {
    if window.start >= window.end {
        return WindowRows::default();
    }
    let selected = selected(layers, segment.num_layers());
    let (props, events) = match persistent {
        // a property set before the window persists into it
        true => (
            RowQuery::Before(window.end),
            RowQuery::In(after(window.start)..window.end),
        ),
        false => (RowQuery::In(window.clone()), RowQuery::In(window.clone())),
    };
    let mut rows = WindowRows::default();
    // nodes added without a layer are in every layer's view
    let with_static = (!selected.contains(&STATIC_GRAPH_LAYER_ID)).then_some(STATIC_GRAPH_LAYER_ID);
    for layer in with_static.into_iter().chain(selected.iter().copied()) {
        rows |= segment.node_rows(NodeStream::Props, layer, &props);
    }
    for &layer in &selected {
        rows |= segment.node_rows(NodeStream::EdgeAdditions, layer, &events);
        rows |= segment.node_rows(NodeStream::EdgeDeletions, layer, &events);
        if persistent {
            rows |= node_live(segment, layer, after(window.start));
        }
    }
    rows.settled()
}

/// The nodes with a live edge in `layer` at `t`. A node with an edge added and none deleted
/// before `t` has one. With both, which edge each event is of decides, which only the edge log
/// holds: those nodes are left to the check.
fn node_live(segment: &dyn NodeIndexRows, layer: LayerId, t: EventTime) -> WindowRows {
    let before = RowQuery::Before(t);
    let added = segment.node_rows(NodeStream::EdgeAdditions, layer, &before);
    let deleted = segment.node_rows(NodeStream::EdgeDeletions, layer, &before);
    let sure = &added.sure - &deleted.any();
    let maybe = added.any() - &sure;
    WindowRows { sure, maybe }
}

fn edge_rows(
    segment: &dyn EdgeIndexRows,
    persistent: bool,
    layers: &LayerIds,
    window: &Range<EventTime>,
) -> WindowRows {
    let mut rows = WindowRows::default();
    if window.start >= window.end {
        return rows;
    }
    for layer in selected(layers, segment.num_layers()) {
        if persistent {
            let start = after(window.start);
            let inside = RowQuery::In(start..window.end);
            rows |= segment.edge_rows(EdgeUpdates::Any, layer, &inside);
            rows |= segment.edges_live(layer, start);
        } else {
            let inside = RowQuery::In(window.clone());
            rows |= segment.edge_rows(EdgeUpdates::Any, layer, &inside);
        }
    }
    rows.settled()
}
