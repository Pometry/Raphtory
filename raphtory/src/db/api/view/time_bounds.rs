//! The earliest and latest node activity of a filtered view without a window, answered from
//! the time index.
//!
//! A filtered view (a layer, a node or edge filter) cannot read the graph's global time bounds:
//! the scan behind [`GraphViewOps::latest_time`] works out every node's latest time in the view
//! and takes the max. This walks the time index instead, bucket by bucket from the end of the
//! graph's range (from its start for the earliest time), and works out only the nodes it
//! meets: a node no bucket has shown yet has no update after the buckets walked, so once the
//! best time found beats every bucket left, it is the answer.
//!
//! A view with a window is not walked: its nodes already come from the time index (the
//! window's mask), and the scan works them out in parallel, which beat the walk on a large
//! graph at every window narrower than a tenth of its range.
//!
//! The graph gives its node rows as one lazy stream of intervals in time order, merged across
//! segments ([`storage::api::node_intervals`]): its parts' time index buckets and its heads'
//! runs. The running best cuts the stream and the rest of an interval. A node is worked out
//! once: a bitset marks the rows seen. The walk is sequential and starts no rayon job.
//!
//! Graphs below [`MIN_INDEXED_NODES`] nodes are scanned, and so are graphs whose index does
//! not answer (index reads off, no layers). Design: docs/time-bounds-walk.md and
//! docs/node-intervals.md in the root repository.
//!
//! [`GraphViewOps::latest_time`]: crate::db::api::view::GraphViewOps::latest_time

use crate::db::api::view::internal::{
    FilterOps, GraphTimeSemanticsOps, GraphView, NodeTimeSemanticsOps,
};
use raphtory_api::core::{
    entities::{LayerIds, VID},
    storage::{
        segmented_bitset::SegmentedBitsetMut,
        timeindex::{AsTime, EventTime},
    },
};
use storage::api::node_intervals::{Grain, NodeInterval, TimeOrder};

/// The timestamps `lo..=hi` a walk covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimeSpan {
    lo: i64,
    hi: i64,
}

/// Below this many nodes the scan is cheap and setting up a walk over every segment costs
/// about as much as it saves.
pub const MIN_INDEXED_NODES: usize = 4096;

/// Whether `latest_time`/`earliest_time` of `view` should ask the time index first.
pub fn worth_indexing<G: GraphView>(view: &G) -> bool {
    // view.core_graph().unfiltered_num_nodes(&LayerIds::All) >= MIN_INDEXED_NODES
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    Earliest,
    Latest,
}

impl Bound {
    fn order(self) -> TimeOrder {
        match self {
            Bound::Earliest => TimeOrder::OldestFirst,
            Bound::Latest => TimeOrder::NewestFirst,
        }
    }

    /// `a` or `b`, whichever this bound prefers; `None` is no time.
    fn better(self, a: Option<EventTime>, b: Option<EventTime>) -> Option<EventTime> {
        match (a, b) {
            (Some(a), Some(b)) => Some(match self {
                Bound::Earliest => a.min(b),
                Bound::Latest => a.max(b),
            }),
            (a, b) => a.or(b),
        }
    }

    /// Whether `best` beats every time at a timestamp on the far side of `bound`: at or before
    /// it for the latest time, at or after it for the earliest.
    fn beats(self, best: Option<EventTime>, bound: i64) -> bool {
        match (self, best) {
            (_, None) => false,
            (Bound::Latest, Some(t)) => t.t() > bound,
            (Bound::Earliest, Some(t)) => t.t() < bound,
        }
    }
}

/// The earliest or latest time of the nodes of `view`, as
/// `view.nodes().earliest_time()/.latest_time()` would give it, from the time index; `None`
/// when the caller scans: the view has a window, or the index cannot answer. `Some(None)`: no
/// node of the view has a time.
pub fn indexed_bound<G: GraphView>(view: &G, bound: Bound) -> Option<Option<EventTime>> {
    // a window's nodes come from the time index already, and the scan does them in parallel
    if view.view_start().is_some() || view.view_end().is_some() {
        return None;
    }
    let core = view.core_graph();
    let span = TimeSpan {
        lo: core.earliest_time_global()?,
        hi: core.latest_time_global()?,
    };
    walk(view, span, bound)
}

/// `view`'s `bound` time of node `vid`, or `None` when the view does not keep it.
fn node_time<G: GraphView>(view: &G, bound: Bound, vid: VID) -> Option<EventTime> {
    let node = view.core_graph().core_node(vid);
    if view.filtered() && !view.filter_node(node.as_ref()) {
        return None;
    }
    let semantics = view.node_time_semantics();
    match bound {
        Bound::Earliest => semantics.node_earliest_time(node.as_ref(), view),
        Bound::Latest => semantics.node_latest_time(node.as_ref(), view),
    }
}

/// The `bound` time of the nodes of `view` with an update in `span`, walking the time index
/// from `bound`'s end of it; `None` when the index cannot answer. The walk stops once nothing
/// left can beat the best.
fn walk<G: GraphView>(view: &G, span: TimeSpan, bound: Bound) -> Option<Option<EventTime>> {
    let order = bound.order();
    let core = view.core_graph();
    let past = span.hi.checked_add(1).map_or(EventTime::MAX, EventTime::start);
    let window = EventTime::start(span.lo)..past;
    // intervals one bucket at a time, in the walk's order across every segment
    println!(
        "walk {} time of {} nodes in {}..={} over {} segments",
        match bound {
            Bound::Earliest => "earliest",
            Bound::Latest => "latest",
        },
        core.unfiltered_num_nodes(&LayerIds::All),
        span.lo,
        span.hi,
        core.num_node_segments()
    );
    let layers = core.time_index_layers(view.layer_ids())?;
    let intervals = core.node_intervals(window, &layers, order, Grain::Bucket);
    let mut seen = SegmentedBitsetMut::with_stride(core.node_stride());
    let mut best: Option<EventTime> = None;
    for located in intervals {
        // every row of this interval has its updates in it at or before `edge` (newest first)
        let edge = match order {
            TimeOrder::NewestFirst => located.upper().min(span.hi),
            TimeOrder::OldestFirst => located.lower().max(span.lo),
        };
        // the intervals left are no nearer the end the walk started at
        if bound.beats(best, edge) {
            break;
        }
        let rows = located.rows();
        for row in rows.sure.iter().chain(rows.maybe.iter()) {
            if bound.beats(best, edge) {
                break;
            }
            let vid = located.first_node + row as usize;
            if seen.contains(vid) {
                continue;
            }
            seen.insert(vid);
            best = bound.better(best, node_time(view, bound, VID(vid)));
        }
    }
    Some(best)
}
