//! The earliest and latest node activity of a filtered view, answered from the time index.
//!
//! A filtered view (a layer, a window, a node or edge filter) cannot read the graph's global
//! time bounds: the scan behind [`GraphViewOps::latest_time`] works out every node's latest time
//! in the view and takes the max. The time index answers which nodes have an update in a window
//! instead, so this asks it for a narrow window at the end of the view's time range, `[hi - w,
//! hi)`, doubling `w` until a node of the view has an update in it. Only that window's nodes are
//! then worked out: a node with no update in it has its latest time before it, so before theirs.
//! `earliest_time` is the same from the start of the range.
//!
//! The first window is a millionth of the range and each is twice the last, so at most about
//! 21 lookups over the segments cover any range; no node is checked twice, so at worst every
//! node in the range is checked once, as the scan does. Graphs below [`MIN_INDEXED_NODES`]
//! nodes are scanned: there the lookups cost more than they save.
//!
//! Two ways to run it, picked by [`set_parallel_time_bounds`] (or
//! `RAPHTORY_PARALLEL_TIME_BOUNDS=1`): sequential, which starts no rayon job and so never has a
//! worker that waits on it pick up other work on top of its stack, or on rayon, segments and
//! nodes in parallel. Sequential is the default.
//!
//! TODO: this algorithm needs improving and we'll come back to it. The growing window is not
//! needed, because the time index already defines a window size: its buckets. What is wanted
//! is an iterator over the time index buckets of a range that walks them forward (for
//! `earliest_time`) or backward (for `latest_time`) and stops at the first bucket that holds a
//! node of the view. That replaces the doubling window and the repeated lookups over every
//! segment.

use crate::db::api::view::internal::{
    FilterOps, GraphTimeSemanticsOps, GraphView, NodeTimeSemanticsOps,
};
use raphtory_api::core::storage::timeindex::AsTime;
use raphtory_api::core::{
    entities::{LayerIds, VID},
    storage::timeindex::EventTime,
};
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::sync::{
    atomic::{AtomicU8, Ordering},
    LazyLock,
};
use storage::api::time_index::{TimeWindow, WindowBitmaps};

/// 0: unset, read the environment; 1: sequential; 2: rayon.
static MODE: AtomicU8 = AtomicU8::new(0);

static ENV_PARALLEL: LazyLock<bool> = LazyLock::new(|| {
    std::env::var("RAPHTORY_PARALLEL_TIME_BOUNDS").is_ok_and(|v| v == "1" || v == "true")
});

/// Whether [`indexed_bound`] runs on rayon; process-wide.
pub fn set_parallel_time_bounds(parallel: bool) {
    MODE.store(if parallel { 2 } else { 1 }, Ordering::Relaxed);
}

/// Below this many nodes the scan is cheap and each time-index lookup, a walk over every
/// segment, costs about as much as it saves.
pub const MIN_INDEXED_NODES: usize = 4096;

/// Whether `latest_time`/`earliest_time` of `view` should ask the time index first.
pub fn worth_indexing<G: GraphView>(view: &G) -> bool {
    view.core_graph().unfiltered_num_nodes(&LayerIds::All) >= MIN_INDEXED_NODES
}

/// Whether [`indexed_bound`] runs on rayon.
pub fn parallel_time_bounds() -> bool {
    match MODE.load(Ordering::Relaxed) {
        0 => *ENV_PARALLEL,
        mode => mode == 2,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    Earliest,
    Latest,
}

/// The earliest or latest time of the nodes of `view`, as
/// `view.nodes().earliest_time()/.latest_time()` would give it, from the time index; `None`
/// when the index cannot answer (persistent semantics, index reads off, no layers), and the
/// caller scans. `Some(None)`: no node of the view has a time.
pub fn indexed_bound<G: GraphView>(
    view: &G,
    bound: Bound,
    parallel: bool,
) -> Option<Option<EventTime>> {
    // a persistent node's times depend on edges alive from before the window, which a window
    // of the index does not see
    if view.node_time_semantics().is_persistent() {
        return None;
    }
    let core = view.core_graph();
    let layers = view.layer_ids();
    // the view's time range, inside the graph's
    let first = EventTime::start(core.earliest_time_global()?);
    let after_last = EventTime::start(core.latest_time_global()?.saturating_add(1));
    let lo = view.view_start().map_or(first, |start| start.max(first));
    let hi = view
        .view_end()
        .map_or(after_last, |end| end.min(after_last));
    if lo >= hi {
        return Some(None);
    }
    let window_nodes = |window: &TimeWindow| -> Option<WindowBitmaps> {
        if parallel {
            core.window_nodes(window, layers)
        } else {
            core.window_nodes_seq(window, layers)
        }
    };
    let node_time = |vid: usize| -> Option<EventTime> {
        let node = core.core_node(VID(vid));
        if view.filtered() && !view.filter_node(node.as_ref()) {
            return None;
        }
        let semantics = view.node_time_semantics();
        match bound {
            Bound::Earliest => semantics.node_earliest_time(node.as_ref(), view),
            Bound::Latest => semantics.node_latest_time(node.as_ref(), view),
        }
    };
    let better = |a: Option<EventTime>, b: Option<EventTime>| match bound {
        Bound::Latest => a.max(b),
        // `None` is no time, not the earliest one
        Bound::Earliest => match (a, b) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        },
    };
    // the best time of the nodes checked so far: a wider window holds the narrower one's
    // nodes again, and none is checked twice, so the whole walk checks each node at most once
    let mut best: Option<EventTime> = None;
    let mut seen = FxHashSet::<usize>::default();
    // a millionth of the range to start, doubling: at most about 21 lookups whatever the
    // range, where doubling from 1 would take one per bit of it
    let range = hi.t().saturating_sub(lo.t()).max(1);
    let mut width: i64 = (range >> 20).max(1);
    loop {
        // the window at the `bound` end of `[lo, hi)`, `width` wide or all of it
        let (start, end) = match bound {
            Bound::Latest => {
                let start = EventTime::start(hi.0.saturating_sub(width)).max(lo);
                (start, hi)
            }
            Bound::Earliest => {
                let end = EventTime::start(lo.0.saturating_add(width)).min(hi);
                (lo, end)
            }
        };
        let whole = start <= lo && end >= hi;
        let window = TimeWindow {
            persistent: false,
            start,
            end,
        };
        let candidates = window_nodes(&window)?;
        let new: Vec<usize> = candidates
            .candidates()
            .filter(|id| seen.insert(*id))
            .collect();
        let found = if parallel {
            let times = new.into_par_iter().filter_map(node_time);
            match bound {
                Bound::Latest => times.max(),
                Bound::Earliest => times.min(),
            }
        } else {
            let times = new.into_iter().filter_map(node_time);
            match bound {
                Bound::Latest => times.max(),
                Bound::Earliest => times.min(),
            }
        };
        best = better(best, found);
        // a node not checked yet has no update in the window, so its time is outside it: the
        // best so far is the answer once it is inside the window
        let settled = match (bound, best) {
            (_, None) => false,
            (Bound::Latest, Some(t)) => t >= start,
            (Bound::Earliest, Some(t)) => t < end,
        };
        if settled || whole {
            return Some(best);
        }
        width = width.saturating_mul(2);
    }
}
