//! A segment's node rows as intervals of time, lazily and in time order.
//!
//! A segment, or a locked snapshot of it, gives an iterator of owned [`NodeInterval`]s for an
//! event window: its parts' time index buckets and its heads' runs, each for one layer family.
//! Their bounds are known without reading rows; their rows are materialized only when asked
//! for ([`NodeInterval::rows`]), and an unlocked segment's head is locked only while that
//! happens. Iterators of intervals merge in time order ([`merge_in_order`]) up to the graph,
//! each tagged with its segment's first node ([`Located`]), and become bitmaps at the end.

use crate::{api::time_index::WindowRows, segments::node::segment::MemNodeSegment};
use raphtory_api::core::{
    entities::{LayerId, properties::meta::STATIC_GRAPH_LAYER_ID},
    storage::timeindex::{AsTime, EventTime},
};
use roaring::RoaringBitmap;
use std::ops::Range;

/// Which way intervals come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeOrder {
    /// From the end of the window: for the latest time.
    NewestFirst,
    /// From the start of the window: for the earliest time.
    OldestFirst,
}

/// How finely a segment cuts its rows into intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grain {
    /// A part's buckets one at a time, a head's updates [`HEAD_RUN`] at a time: for readers
    /// that stop early.
    Bucket,
    /// Whole groups of buckets where the window holds them, read from their rollups, and a
    /// head's updates all at once: for readers that read everything.
    Group,
}

/// At [`Grain::Bucket`], a head's run holds at least this many updates, and whole timestamps.
pub const HEAD_RUN: usize = 1024;

/// An interval of a segment's node rows: rows with an update at a timestamp in
/// `lower..=upper`, for the window and layer family it was made for.
pub trait NodeInterval {
    /// Its first timestamp.
    fn lower(&self) -> i64;

    /// Its last timestamp.
    fn upper(&self) -> i64;

    /// Its rows in its window, as positions in its segment: `sure` are in the window, `maybe`
    /// may be. Computed on each call.
    fn rows(&self) -> WindowRows;
}

/// An interval of the segment whose first node is `first_node`.
#[derive(Debug, Clone)]
pub struct Located<I> {
    pub first_node: usize,
    pub interval: I,
}

impl<I: NodeInterval> NodeInterval for Located<I> {
    fn lower(&self) -> i64 {
        self.interval.lower()
    }

    fn upper(&self) -> i64 {
        self.interval.upper()
    }

    fn rows(&self) -> WindowRows {
        self.interval.rows()
    }
}

/// Whether `a` comes before `b` in `order`: the later upper bound first newest first, the
/// earlier lower bound first oldest first.
pub fn comes_first(order: TimeOrder, a: &impl NodeInterval, b: &impl NodeInterval) -> bool {
    match order {
        TimeOrder::NewestFirst => a.upper() > b.upper(),
        TimeOrder::OldestFirst => a.lower() < b.lower(),
    }
}

/// Iterators of intervals, each in `order`, merged lazily into one in `order`.
pub fn merge_in_order<I: NodeInterval>(
    sources: impl IntoIterator<Item = impl Iterator<Item = I>>,
    order: TimeOrder,
) -> impl Iterator<Item = I> {
    itertools::kmerge_by(sources, move |a: &I, b: &I| comes_first(order, a, b))
}

/// `iter` oldest first, or reversed for newest first.
pub fn in_order<I: DoubleEndedIterator>(
    iter: I,
    order: TimeOrder,
) -> itertools::Either<I, std::iter::Rev<I>> {
    match order {
        TimeOrder::OldestFirst => itertools::Either::Left(iter),
        TimeOrder::NewestFirst => itertools::Either::Right(iter.rev()),
    }
}

/// `(layer, events, props)` of the families the node rows of `layers` are read from: each
/// selected layer's edge events and property updates, and the static layer's property updates
/// always (node history is there), as `TimeWindow::segment_rows` reads them.
pub fn families(layers: &[LayerId]) -> impl Iterator<Item = (LayerId, bool, bool)> {
    // let mut families: Vec<_> = layers.iter().map(|id| (*id, true, true)).collect();
    // if !families.iter().any(|(id, _, _)| *id == STATIC_GRAPH_LAYER_ID) {
    //     families.push((STATIC_GRAPH_LAYER_ID, false, true));
    // }
    // families
    // just iterators
    let has_static = layers.iter().any(|id| *id == STATIC_GRAPH_LAYER_ID);
    layers
        .iter()
        .map(|id| (*id, true, true))
        .chain(std::iter::once((STATIC_GRAPH_LAYER_ID, false, true)).filter(move |_| !has_static))

}

/// The part of `window` at timestamps `lower..=upper`.
pub fn clip(window: &Range<EventTime>, lower: i64, upper: i64) -> Range<EventTime> {
    let past = upper.checked_add(1).map_or(EventTime::MAX, EventTime::start);
    let start = window.start.max(EventTime::start(lower));
    start..window.end.min(past)
}

/// `head`'s updates of one family in `window` as runs of whole timestamps `(lower, upper)`,
/// oldest first: one run at [`Grain::Group`], runs of at least [`HEAD_RUN`] updates at
/// [`Grain::Bucket`]. The runs' bounds come from the head as it is now; read it under the lock
/// that keeps it so.
pub fn head_runs(
    head: &MemNodeSegment,
    layer: LayerId,
    events: bool,
    props: bool,
    window: Range<EventTime>,
    grain: Grain,
) -> Vec<(i64, i64)> {
    let Some(properties) = head.get_layer(layer).map(|container| container.properties()) else {
        return Vec::new();
    };
    if grain == Grain::Group {
        let bounds = properties.time_bounds_in(props, events, window);
        return bounds.map(|(first, last)| (first.t(), last.t())).into_iter().collect();
    }
    let mut runs = Vec::new();
    let mut run: Option<(i64, i64, usize)> = None;
    for time in properties.times_in(props, events, window) {
        let t = time.t();
        run = match run {
            // a full run ends where its last timestamp does
            Some((lower, upper, count)) if count >= HEAD_RUN && t > upper => {
                runs.push((lower, upper));
                Some((t, t, 1))
            }
            Some((lower, _, count)) => Some((lower, t, count + 1)),
            None => Some((t, t, 1)),
        };
    }
    runs.extend(run.map(|(lower, upper, _)| (lower, upper)));
    runs
}

/// `head`'s rows updated in event `window` in one family: the head holds every update's
/// time, so they are all `sure`.
pub fn head_rows(
    head: &MemNodeSegment,
    layer: LayerId,
    events: bool,
    props: bool,
    window: Range<EventTime>,
) -> WindowRows {
    let sure: RoaringBitmap = head
        .get_layer(layer)
        .into_iter()
        .flat_map(|container| container.updated_in(props, events, window.clone()))
        .map(|(pos, _)| pos.0)
        .collect();
    WindowRows {
        sure,
        maybe: RoaringBitmap::new(),
    }
}
