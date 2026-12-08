use crate::segments::{HasRow, SegmentContainer};
use raphtory_api::core::{
    entities::{LayerId, properties::meta::STATIC_GRAPH_LAYER_ID},
    storage::{
        segmented_bitset::{SegmentedBitset, SegmentedBitsetMut},
        timeindex::EventTime,
    },
};
use rayon::prelude::*;
use roaring::RoaringBitmap;

/// A window `[start, end)` by event time; an unbounded side is `EventTime::MIN` or
/// `EventTime::MAX`.
#[derive(Debug, Clone, Copy)]
pub struct TimeWindow {
    pub persistent: bool,
    pub start: EventTime,
    pub end: EventTime,
}

/// The ids in a window, as per-segment bitmaps: `sure` are in it, nothing outside
/// `sure ∪ maybe` is, and the two are disjoint.
#[derive(Debug, Clone)]
pub struct WindowBitmaps {
    sure: SegmentedBitsetMut,
    maybe: SegmentedBitsetMut,
}

impl WindowBitmaps {
    /// Segment `i`'s answer is the `i`th of `rows`.
    pub fn from_segments(
        stride: u32,
        rows: impl IndexedParallelIterator<Item = WindowRows>,
    ) -> Self {
        let (sure, maybe) = rows.map(|rows| (rows.sure, rows.maybe)).unzip();
        let stride = stride as usize;
        Self {
            sure: SegmentedBitsetMut::from_segments(stride, sure),
            maybe: SegmentedBitsetMut::from_segments(stride, maybe),
        }
    }

    /// [`Self::from_segments`] on the calling thread: segment `i`'s answer is the `i`th of
    /// `rows`.
    pub fn from_segments_seq(stride: u32, rows: impl IntoIterator<Item = WindowRows>) -> Self {
        let (sure, maybe) = rows.into_iter().map(|rows| (rows.sure, rows.maybe)).unzip();
        let stride = stride as usize;
        Self {
            sure: SegmentedBitsetMut::from_segments(stride, sure),
            maybe: SegmentedBitsetMut::from_segments(stride, maybe),
        }
    }

    /// Every id that may be in the window, `sure` or `maybe`, in increasing order and
    /// unchecked.
    pub fn candidates(&self) -> impl Iterator<Item = usize> + '_ {
        let stride = self.sure.stride();
        self.sure
            .segments()
            .iter()
            .zip(self.maybe.segments())
            .enumerate()
            .flat_map(move |(segment, (sure, maybe))| {
                let start = segment * stride;
                (sure | maybe)
                    .into_iter()
                    .map(move |pos| start + pos as usize)
            })
    }

    /// The ids in the window: `sure`, plus the ids of `maybe` that pass `check`, checked
    /// segment by segment in parallel.
    pub fn verified(self, check: impl Fn(usize) -> bool + Sync) -> SegmentedBitset {
        let Self { mut sure, maybe } = self;
        let stride = sure.stride();
        let segments = sure.segments_mut().par_iter_mut().zip(maybe.segments());
        segments
            .enumerate()
            .filter(|(_, (_, maybe))| !maybe.is_empty())
            .for_each(|(segment, (sure, maybe))| {
                let start = segment * stride;
                sure.extend(maybe.iter().filter(|pos| check(start + *pos as usize)));
            });
        sure.freeze()
    }

    /// The ids sure to be in the window.
    pub fn sure(&self) -> &SegmentedBitsetMut {
        &self.sure
    }

    /// The ids to check.
    pub fn maybe(&self) -> &SegmentedBitsetMut {
        &self.maybe
    }
}

/// A segment's answer for a window, as positions in that segment: `sure` are in the window,
/// nothing outside `sure ∪ maybe` is, and the two are disjoint.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowRows {
    pub sure: RoaringBitmap,
    pub maybe: RoaringBitmap,
}

impl WindowRows {
    fn union(&mut self, other: WindowRows) {
        self.sure |= other.sure;
        self.maybe |= other.maybe;
    }

    /// `unsure`: nothing is sure.
    fn settle(mut self, unsure: bool) -> Self {
        if unsure {
            self.maybe |= std::mem::take(&mut self.sure);
        } else {
            self.maybe -= &self.sure;
        }
        self
    }
}

/// One part's answer for a window, as segment-local positions of one layer.
#[derive(Debug, Clone, Default)]
pub struct PartAnswer {
    /// Updated inside the window.
    pub sure: RoaringBitmap,
    /// Updated in a bound bucket; disjoint from `sure`.
    pub maybe: RoaringBitmap,
    /// Persistent: alive at the window start by this part alone.
    pub alive: RoaringBitmap,
    /// Persistent: updated at or before the start bucket; holds `alive`.
    pub touched: RoaringBitmap,
}

impl TimeWindow {
    /// The answer of a segment over the selected `layers`. `layer(layer, act, prop)` answers
    /// one layer. Node history always reads the static layer's properties. Nothing is sure
    /// when the window is empty. A graph without edge layers selects none, and its nodes are
    /// still answered from the static layer.
    pub fn segment_rows(
        &self,
        nodes: bool,
        layers: impl IntoIterator<Item = LayerId>,
        layer: impl Fn(LayerId, bool, bool) -> WindowRows,
    ) -> WindowRows {
        let mut has_static = false;
        let mut rows = WindowRows::default();
        for id in layers {
            has_static |= id == STATIC_GRAPH_LAYER_ID;
            rows.union(layer(id, true, nodes));
        }
        if nodes && !has_static {
            rows.union(layer(STATIC_GRAPH_LAYER_ID, false, true));
        }
        rows.settle(self.start == self.end)
    }

    /// One layer's answer from its `parts`' answers (a part without times has none) and its
    /// rows in `heads`, the mutable and frozen heads. `props` and `events` pick the heads'
    /// reverse time indexes.
    pub fn layer_rows<'a, T: HasRow + 'a>(
        &self,
        parts: impl IntoIterator<Item = PartAnswer>,
        heads: impl IntoIterator<Item = &'a SegmentContainer<T>>,
        props: bool,
        events: bool,
    ) -> WindowRows {
        let head = self.head_rows(heads, props, events);
        let mut rows = LayerRows::new(self.persistent, &head.maybe);
        parts.into_iter().for_each(|part| rows.add(part));
        let mut rows = rows.finish();
        rows.sure |= head.sure;
        rows.maybe -= &rows.sure;
        rows
    }

    /// Rows of `heads` updated in the window: the heads hold every update's event time, so
    /// an event window is answered exactly. Persistent windows also read updates before the
    /// start, which may decide a row, and so are all `maybe`.
    fn head_rows<'a, T: HasRow + 'a>(
        &self,
        heads: impl IntoIterator<Item = &'a SegmentContainer<T>>,
        props: bool,
        events: bool,
    ) -> WindowRows {
        let from = if self.persistent {
            EventTime::MIN
        } else {
            self.start
        };
        let mut rows = WindowRows::default();
        let updates = heads
            .into_iter()
            .flat_map(|head| head.updated_in(props, events, from..self.end));
        let found = if self.persistent {
            &mut rows.maybe
        } else {
            &mut rows.sure
        };
        found.extend(updates.map(|(pos, _)| pos.0));
        rows
    }
}

/// [`combine_layer`] fed one part at a time.
struct LayerRows {
    persistent: bool,
    sure: RoaringBitmap,
    maybe: RoaringBitmap,
    /// Persistent: touched by an earlier part or a head.
    seen: RoaringBitmap,
    /// Persistent: touched twice, so which update is last is unknown.
    multi: RoaringBitmap,
    /// Persistent: alive at the start by one part.
    alive: RoaringBitmap,
}

impl LayerRows {
    fn new(persistent: bool, heads: &RoaringBitmap) -> Self {
        Self {
            persistent,
            sure: RoaringBitmap::new(),
            maybe: heads.clone(),
            seen: heads.clone(),
            multi: RoaringBitmap::new(),
            alive: RoaringBitmap::new(),
        }
    }

    fn add(&mut self, part: PartAnswer) {
        self.sure |= part.sure;
        self.maybe |= part.maybe;
        if self.persistent {
            self.multi |= &self.seen & &part.touched;
            self.seen |= part.touched;
            self.alive |= part.alive;
        }
    }

    fn finish(mut self) -> WindowRows {
        if self.persistent {
            self.sure |= self.alive - &self.multi;
            self.maybe |= self.multi;
        }
        self.maybe -= &self.sure;
        WindowRows {
            sure: self.sure,
            maybe: self.maybe,
        }
    }
}

/// `(sure, maybe)` of one segment in one layer. `parts` are the layer's part answers, in any
/// order; `heads` are the positions with a row in the frozen or mutable head.
pub fn combine_layer(
    persistent: bool,
    parts: impl IntoIterator<Item = PartAnswer>,
    heads: &RoaringBitmap,
) -> WindowRows {
    let mut rows = LayerRows::new(persistent, heads);
    parts.into_iter().for_each(|part| rows.add(part));
    rows.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn rows(sure: &[u32], maybe: &[u32]) -> WindowRows {
        WindowRows {
            sure: sure.iter().copied().collect(),
            maybe: maybe.iter().copied().collect(),
        }
    }

    /// Sure ids are kept unchecked; only Maybe ids are checked, and those that pass join them.
    #[test]
    fn verified_keeps_sure_ids_and_checks_only_maybe_ones() {
        let answers = [rows(&[1], &[2, 3]), rows(&[], &[]), rows(&[0], &[1])];
        let bitmaps = WindowBitmaps::from_segments(4, answers.into_par_iter());
        let ids = |set: &SegmentedBitsetMut| set.clone().freeze().iter().collect::<Vec<_>>();
        assert_eq!(ids(bitmaps.sure()), [1, 8]);
        assert_eq!(ids(bitmaps.maybe()), [2, 3, 9]);
        let checked = Mutex::new(Vec::new());
        let verified = bitmaps.verified(|id| {
            checked.lock().unwrap().push(id);
            id % 3 == 0
        });
        let mut checked = checked.into_inner().unwrap();
        checked.sort();
        assert_eq!(checked, [2, 3, 9]);
        assert_eq!(verified.iter().collect::<Vec<_>>(), [1, 3, 8, 9]);
        assert_eq!(verified.stride(), 4);
    }
}
