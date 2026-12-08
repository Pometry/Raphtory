//! A segment's node rows as intervals of time, lazily and in time order.
//!
//! A locked segment gives an iterator of owned [`NodeInterval`]s for an event window: its
//! parts' time index buckets and its heads, each for one layer family. Their bounds are known
//! without reading rows; their rows are materialized only when asked for
//! ([`NodeInterval::rows`]). Iterators of intervals merge in time order
//! ([`merge_in_order`]) up to the graph, and become bitmaps at the end.

use crate::{api::time_index::WindowRows, segments::node::segment::MemNodeSegment};
use raphtory_api::core::{
    entities::{LayerId, properties::meta::STATIC_GRAPH_LAYER_ID},
    storage::timeindex::{AsTime, EventTime},
};
use roaring::RoaringBitmap;
use std::ops::Range;

pub use crate::api::time_buckets::TimeOrder;

/// How finely a segment's parts cut their buckets into intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grain {
    /// One bucket an interval: for readers that stop early.
    Bucket,
    /// Whole groups of buckets where the window holds them, read from their rollups: for
    /// readers that read everything.
    Group,
}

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
pub fn families(layers: impl Iterator<Item = LayerId>) -> Vec<(LayerId, bool, bool)> {
    let mut families: Vec<_> = layers.map(|id| (id, true, true)).collect();
    if !families.iter().any(|(id, _, _)| *id == STATIC_GRAPH_LAYER_ID) {
        families.push((STATIC_GRAPH_LAYER_ID, false, true));
    }
    families
}

/// The first and last timestamp of `head`'s updates of one family in `window`.
pub fn head_span(
    head: &MemNodeSegment,
    layer: LayerId,
    events: bool,
    props: bool,
    window: Range<EventTime>,
) -> Option<(i64, i64)> {
    let container = head.get_layer(layer)?;
    let (first, last) = container
        .properties()
        .time_bounds_in(props, events, window)?;
    Some((first.t(), last.t()))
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
