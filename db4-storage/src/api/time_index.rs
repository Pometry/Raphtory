use crate::segments::{HasRow, SegmentContainer};
use raphtory_api::core::{
    entities::{LayerId, LayerIds, LayerVariants, properties::meta::STATIC_GRAPH_LAYER_ID},
    storage::{
        segmented_bitset::{SegmentedBitset, SegmentedBitsetMut},
        timeindex::{AsTime, EventTime},
    },
};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::ops::Range;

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

    /// No ids, over segments of `stride` ids.
    pub fn empty(stride: usize) -> Self {
        Self {
            sure: SegmentedBitsetMut::with_stride(stride),
            maybe: SegmentedBitsetMut::with_stride(stride),
        }
    }

    /// The ids in either window: sure in either is sure.
    pub fn union(mut self, other: &Self) -> Self {
        self.sure.union_with(&other.sure);
        self.maybe.union_with(&other.maybe);
        let sure = self.sure.segments().to_vec();
        for (maybe, sure) in self.maybe.segments_mut().iter_mut().zip(&sure) {
            *maybe -= sure;
        }
        self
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

    /// The ids sure to be in the window. For tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn sure(&self) -> &SegmentedBitsetMut {
        &self.sure
    }

    /// The ids to check. For tests.
    #[cfg(any(test, feature = "test-utils"))]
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
    /// Persistent: of `touched`, every row with a deletion before the start bucket, and maybe
    /// some deleted later.
    pub deleted: RoaringBitmap,
    /// Persistent: updated in the start bucket, so whether before or after the start is
    /// unknown.
    pub at_start: RoaringBitmap,
}

impl TimeWindow {
    /// The answer of a segment over the selected `layers`; the segment holds `num_layers`
    /// layers (the static layer included), which `LayerIds::All` selects past the static one.
    /// `layer(layer, act, prop)` answers one layer. Node history always reads the static
    /// layer's properties. Nothing is sure when the window is empty. A graph without edge
    /// layers selects none, and its nodes are still answered from the static layer.
    pub fn segment_rows(
        &self,
        nodes: bool,
        layers: &LayerIds,
        num_layers: usize,
        layer: impl Fn(LayerId, bool, bool) -> WindowRows,
    ) -> WindowRows {
        let mut has_static = false;
        let mut rows = WindowRows::default();
        let ids = match layers {
            LayerIds::None => LayerVariants::None(std::iter::empty()),
            LayerIds::All => LayerVariants::All((1..num_layers).map(LayerId)),
            LayerIds::One(id) => LayerVariants::One(std::iter::once(*id)),
            LayerIds::Multiple(ids) => LayerVariants::Multiple(ids.iter()),
        };
        for id in ids {
            has_static |= id == STATIC_GRAPH_LAYER_ID;
            rows.union(layer(id, true, nodes));
        }
        if nodes && !has_static {
            rows.union(layer(STATIC_GRAPH_LAYER_ID, false, true));
        }
        rows.settle(self.start == self.end)
    }

    /// One layer's answer from its `parts`' answers (a part without times has none) and its
    /// rows in `heads`, the mutable and frozen heads. `nodes` says whose heads they are;
    /// `props` and `events` pick the heads' reverse time indexes (edges: both).
    pub fn layer_rows<'a, T: HasRow + 'a>(
        &self,
        parts: impl IntoIterator<Item = PartAnswer>,
        heads: impl IntoIterator<Item = &'a SegmentContainer<T>>,
        nodes: bool,
        props: bool,
        events: bool,
    ) -> WindowRows {
        let mut rows = LayerRows::new(self.persistent, &RoaringBitmap::new());
        for head in heads {
            rows.add(self.head_answer(head, nodes, props, events));
        }
        parts.into_iter().for_each(|part| rows.add(part));
        rows.finish()
    }

    /// The answer of one head. The heads hold every update's event time, so an event window
    /// is answered exactly. A persistent window folds the updates at its start's timestamp
    /// into the state at the start: those after are sure, node properties before the end are
    /// sure, and those before decide which rows are alive at the start, unless a deletion
    /// does.
    fn head_answer<T: HasRow>(
        &self,
        head: &SegmentContainer<T>,
        nodes: bool,
        props: bool,
        events: bool,
    ) -> PartAnswer {
        let positions = |props: bool, events: bool, window: Range<EventTime>| {
            let updates = head.updated_in(props, events, window);
            updates.map(|(pos, _)| pos.0).collect::<RoaringBitmap>()
        };
        let mut answer = PartAnswer::default();
        if !self.persistent {
            answer.sure = positions(props, events, self.start..self.end);
            return answer;
        }
        let after = EventTime::start(self.start.t().saturating_add(1)).max(self.start);
        // node history: any property update before the end
        let (history, activity) = match nodes {
            true => (props, events),
            false => (false, props || events),
        };
        answer.sure = positions(history, false, EventTime::MIN..self.end);
        if activity {
            answer.sure |= positions(props && !nodes, events, after..self.end);
            answer.touched = positions(props && !nodes, events, EventTime::MIN..after);
            let deleted = head.deleted_in(!nodes, EventTime::MIN..after);
            answer.deleted = deleted.map(|pos| pos.0).collect();
            answer.deleted &= &answer.touched;
            // re-added after a deletion or not: the row's own check decides
            answer.maybe = answer.deleted.clone();
            answer.alive = &answer.touched - &answer.deleted;
        }
        answer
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
    /// Persistent: deleted before the start by one part.
    deleted: RoaringBitmap,
    /// Persistent: updated in some part's start bucket.
    at_start: RoaringBitmap,
}

impl LayerRows {
    /// `heads`: rows of heads whose times are unknown, so that are `maybe` and may hold a
    /// deletion.
    fn new(persistent: bool, heads: &RoaringBitmap) -> Self {
        Self {
            persistent,
            sure: RoaringBitmap::new(),
            maybe: heads.clone(),
            seen: heads.clone(),
            multi: RoaringBitmap::new(),
            alive: RoaringBitmap::new(),
            deleted: heads.clone(),
            at_start: RoaringBitmap::new(),
        }
    }

    fn add(&mut self, part: PartAnswer) {
        self.sure |= part.sure;
        self.maybe |= part.maybe;
        if self.persistent {
            self.multi |= &self.seen & &part.touched;
            self.seen |= part.touched;
            self.alive |= part.alive;
            self.deleted |= part.deleted;
            self.at_start |= part.at_start;
        }
    }

    /// A row alive by some part is alive at the start unless an update another part holds
    /// may come later and be a deletion: one in a start bucket, or one of a row some part
    /// deleted. A row never deleted is alive whichever of its updates is last.
    fn finish(mut self) -> WindowRows {
        if self.persistent {
            let unsure = (&self.multi & &self.deleted) | &self.at_start;
            self.sure |= self.alive - unsure;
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
