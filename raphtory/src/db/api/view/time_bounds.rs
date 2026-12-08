//! The earliest and latest node activity of a filtered view, answered from the time index.
//!
//! A filtered view (a layer, a window, a node or edge filter) cannot read the graph's global
//! time bounds: the scan behind [`GraphViewOps::latest_time`] works out every node's latest time
//! in the view and takes the max. This walks the time index instead, bucket by bucket from the
//! end of the view's range (from its start for the earliest time), and works out only the
//! nodes it meets: a node no bucket has shown yet has no update after the buckets walked, so
//! once the best time found beats every bucket left, it is the answer.
//!
//! Every segment gives lazy bucket sources (its parts' time index buckets and its heads,
//! [`storage::api::time_buckets`]); a heap orders them by their next bucket's bound. The
//! running best cuts whole sources, the rest of a bucket, and the walk itself. A node is worked
//! out once: a bitset marks the rows seen. The walk is sequential and starts no rayon job.
//!
//! Graphs below [`MIN_INDEXED_NODES`] nodes are scanned, and so are graphs whose index does
//! not answer (index reads off, no layers, a part without a time index, a head frozen while
//! the walk reads it). Design: docs/time-bounds-walk.md in the root repository.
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
use std::collections::BinaryHeap;
use storage::api::time_buckets::{TimeOrder, TimeSpan};

/// Below this many nodes the scan is cheap and setting up a walk over every segment costs
/// about as much as it saves.
pub const MIN_INDEXED_NODES: usize = 4096;

/// Whether `latest_time`/`earliest_time` of `view` should ask the time index first.
pub fn worth_indexing<G: GraphView>(view: &G) -> bool {
    view.core_graph().unfiltered_num_nodes(&LayerIds::All) >= MIN_INDEXED_NODES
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
/// when the index cannot answer and the caller scans. `Some(None)`: no node of the view has
/// a time.
pub fn indexed_bound<G: GraphView>(view: &G, bound: Bound) -> Option<Option<EventTime>> {
    let start = view.view_start();
    let end = view.view_end();
    if let (Some(start), Some(end)) = (start, end) {
        if start >= end {
            return Some(None);
        }
    }
    let core = view.core_graph();
    let first = core.earliest_time_global()?;
    let last = core.latest_time_global()?;
    // timestamps of the view's range, inside the graph's
    let hi = end.map_or(last, |end| end.t().min(last));
    let node_time = |vid: VID| node_time(view, bound, vid);
    match start {
        // a persistent node's times in a window depend on what is alive at its start
        Some(start) if view.node_time_semantics().is_persistent() => {
            persistent_bound(view, bound, start, first, hi)
        }
        start => {
            let lo = start.map_or(first, |start| start.t().max(first));
            if lo > hi {
                return Some(None);
            }
            walk(view, TimeSpan { lo, hi }, bound.order(), bound, true, |_| false, node_time)
        }
    }
}

/// Persistent semantics in a window starting at `start`. A node with no update after
/// `start`'s timestamp can still be in the window: alive at the start (its time is `start`),
/// or with an update at that timestamp. So the nodes with an update at or before it are
/// worked out apart, walking back from the start (`before`), and the rest by walking the
/// window after it (`inside`). `first..=hi` are the graph's timestamps up to the window's end.
fn persistent_bound<G: GraphView>(
    view: &G,
    bound: Bound,
    start: EventTime,
    first: i64,
    hi: i64,
) -> Option<Option<EventTime>> {
    let inside = start
        .t()
        .checked_add(1)
        .map(|lo| TimeSpan { lo: lo.max(first), hi })
        .filter(|span| span.lo <= span.hi);
    let before = Some(TimeSpan {
        lo: first,
        hi: start.t().min(hi),
    })
    .filter(|span| span.lo <= span.hi);
    let node_time = |vid: VID| node_time(view, bound, vid);
    let inside_walk = || match inside {
        Some(span) => walk(view, span, bound.order(), bound, true, |_| false, node_time),
        None => Some(None),
    };
    // no order among the `before` nodes' times: no cuts, only a stop once nothing can do better
    let before_walk = |done: &dyn Fn(Option<EventTime>) -> bool| match before {
        Some(span) => walk(view, span, TimeOrder::NewestFirst, bound, false, done, node_time),
        None => Some(None),
    };
    match bound {
        Bound::Earliest => {
            // nothing in the window is earlier than its start
            let found = before_walk(&|best| best == Some(start))?;
            if found.is_some_and(|t| t.t() == start.t()) {
                // every time inside is at a later timestamp
                return Some(found);
            }
            Some(bound.better(found, inside_walk()?))
        }
        Bound::Latest => {
            let found = inside_walk()?;
            if found.is_some_and(|t| t.t() > start.t()) {
                // a `before` node without an update inside has `start` as its latest time
                return Some(found);
            }
            // the walk inside saw every node with an update there; the rest have `start`
            Some(bound.better(found, before_walk(&|best| best.is_some())?))
        }
    }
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

/// The best time (by `reduce`) `time` gives the nodes of `view` with an update in `span`,
/// walking the time index in `order`; `None` when the index cannot answer. With `cuts`
/// (`reduce` must then go the walk's way) the walk stops once nothing left can beat the best;
/// it always stops once `done` holds of the best.
fn walk<G: GraphView>(
    view: &G,
    span: TimeSpan,
    order: TimeOrder,
    reduce: Bound,
    cuts: bool,
    done: impl Fn(Option<EventTime>) -> bool,
    mut time: impl FnMut(VID) -> Option<EventTime>,
) -> Option<Option<EventTime>> {
    debug_assert!(!cuts || reduce.order() == order, "cuts need the walk's own order");
    let beats = |best: Option<EventTime>, bound: i64| cuts && reduce.beats(best, bound);
    let core = view.core_graph();
    // the next bucket to walk is the greatest key
    let key = |bound: i64| match order {
        TimeOrder::NewestFirst => bound,
        // monotone decreasing without overflow
        TimeOrder::OldestFirst => !bound,
    };
    let mut sources = core.node_buckets(span, view.layer_ids(), order)?;
    // sources by their next bucket; a source that has none never enters
    let mut heap = BinaryHeap::with_capacity(sources.len());
    for (i, (_, source)) in sources.iter_mut().enumerate() {
        if let Some(next) = source.bound().ok()? {
            heap.push((key(next), i));
        }
    }
    let mut seen = SegmentedBitsetMut::with_stride(core.node_stride());
    let mut best: Option<EventTime> = None;
    while let Some((_, i)) = heap.pop() {
        let (offset, source) = &mut sources[i];
        let next = source.bound().ok()?.expect("a source in the heap has a bucket");
        // the heap's top is the best bound left: nothing after it can beat the best
        if beats(best, next) {
            break;
        }
        let bucket = source
            .next_bucket()
            .ok()?
            .expect("a source in the heap has a bucket");
        // every row of this bucket has its updates in it at or before `edge` (newest first)
        let edge = match order {
            TimeOrder::NewestFirst => bucket.upper.min(span.hi),
            TimeOrder::OldestFirst => bucket.lower.max(span.lo),
        };
        for row in bucket.rows.iter() {
            if beats(best, edge) {
                break;
            }
            let vid = *offset + row as usize;
            if seen.contains(vid) {
                continue;
            }
            seen.insert(vid);
            best = reduce.better(best, time(VID(vid)));
            if done(best) {
                return Some(best);
            }
        }
        // the source's later buckets are further from the end the walk started at
        if let Some(next) = source.bound().ok()? {
            if !beats(best, next) {
                heap.push((key(next), i));
            }
        }
    }
    Some(best)
}
