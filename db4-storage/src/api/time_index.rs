//! The time index's primitives. A segment answers, per layer, which of its rows have an update
//! of one stream in a time range or before a time, and which edges are live at a time. It does
//! not know about event or persistent windows: the caller builds those from these answers.
//!
//! Four streams are indexed, each on its own:
//!
//! - [`NodeStream::Props`]: a node's temporal property updates (`NodeHistory::prop_history`);
//! - [`NodeStream::EdgeAdditions`] and [`NodeStream::EdgeDeletions`]: the additions and the
//!   deletions in a node's edge log (`NodeHistory::edge_history`). They are separate because a
//!   node's liveness cannot be merged from them by the index: it depends on which edge each
//!   event is of, which only the edge log holds;
//! - edges ([`EdgeIndexRows`]): an edge's additions and deletions, with the liveness each source
//!   holds for its own updates.
//!
//! Every answer is a `sure` and a `maybe` set ([`WindowRows`]): `sure` rows have an update the
//! question asks for, nothing outside `sure ∪ maybe` has one, and the two are disjoint. A
//! segment's answer combines its flushed parts, which bucket their times and so leave the rows
//! of a bound bucket `maybe`, and its heads, which hold every update's time and answer exactly.

use crate::{
    properties::ReverseIndex,
    segments::{HasRow, SegmentContainer},
};
use raphtory_api::core::{
    entities::LayerId,
    storage::{
        segmented_bitset::{SegmentedBitset, SegmentedBitsetMut, Segments},
        timeindex::EventTime,
    },
};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::ops::{BitOrAssign, Range};

/// The ids of an answer, as per-segment bitmaps: `sure` are in it, nothing outside
/// `sure ∪ maybe` is, and the two are disjoint.
#[derive(Debug, Clone)]
pub struct WindowBitmaps {
    sure: SegmentedBitsetMut,
    maybe: SegmentedBitsetMut,
}

impl WindowBitmaps {
    /// Segment `i`'s answer is the `i`th of `rows`.
    pub fn from_segments(
        max_segment_len: u32,
        rows: impl IndexedParallelIterator<Item = WindowRows>,
    ) -> Self {
        let (sure, maybe) = rows.map(|rows| (rows.sure, rows.maybe)).unzip();
        let max_segment_len = max_segment_len as usize;
        Self {
            sure: SegmentedBitsetMut::from_segments(max_segment_len, sure),
            maybe: SegmentedBitsetMut::from_segments(max_segment_len, maybe),
        }
    }

    /// No ids, over segments of `stride` ids.
    pub fn empty(stride: usize) -> Self {
        Self {
            sure: SegmentedBitsetMut::empty(stride),
            maybe: SegmentedBitsetMut::empty(stride),
        }
    }

    /// The ids in either answer: sure in either is sure.
    pub fn union(mut self, other: &Self) -> Self {
        self.sure.union_with(&other.sure);
        self.maybe.union_with(&other.maybe);
        let sure = self.sure.segments();
        for (maybe, sure) in self.maybe.segments_mut().iter_mut().zip(sure) {
            *maybe -= sure;
        }
        self
    }

    /// Keeps only the ids in `keys`, so the others are never checked.
    pub fn intersect_with<T: Segments>(&mut self, keys: &SegmentedBitset<T>) {
        assert_eq!(
            self.sure.stride(),
            keys.stride(),
            "intersecting id sets of different strides"
        );
        let keys = keys.segments();
        for ids in [&mut self.sure, &mut self.maybe] {
            ids.segments_mut()
                .par_iter_mut()
                .enumerate()
                .for_each(|(segment, ids)| match keys.get(segment) {
                    Some(keys) => *ids &= keys,
                    None => ids.clear(),
                });
        }
    }

    /// Keeps only the ids that pass `keep`, checked segment by segment in parallel.
    pub fn retain(&mut self, keep: impl Fn(usize) -> bool + Sync) {
        let stride = self.sure.stride();
        for ids in [&mut self.sure, &mut self.maybe] {
            ids.segments_mut()
                .par_iter_mut()
                .enumerate()
                .for_each(|(segment, ids)| {
                    let start = segment * stride;
                    ids.retain(|pos| keep(start + pos as usize));
                });
        }
    }

    /// The ids in the answer: `sure`, plus the ids of `maybe` that pass `check`, checked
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

    /// The ids sure to be in the answer. For tests.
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

/// An answer as positions in one segment: `sure` rows are in it, nothing outside
/// `sure ∪ maybe` is, and the two are disjoint.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowRows {
    pub sure: RoaringBitmap,
    pub maybe: RoaringBitmap,
}

impl WindowRows {
    /// An exact answer.
    pub fn exact(sure: RoaringBitmap) -> Self {
        Self {
            sure,
            maybe: RoaringBitmap::new(),
        }
    }

    /// `sure ∪ maybe`: every row that may be in the answer.
    pub fn any(&self) -> RoaringBitmap {
        &self.sure | &self.maybe
    }

    /// Keeps `maybe` disjoint from `sure`.
    pub fn settled(mut self) -> Self {
        self.maybe -= &self.sure;
        self
    }
}

/// The rows in either answer; [`WindowRows::settled`] keeps the result disjoint.
impl BitOrAssign for WindowRows {
    fn bitor_assign(&mut self, other: WindowRows) {
        self.sure |= other.sure;
        self.maybe |= other.maybe;
    }
}

/// A stream of a node segment's time index: the rows with an event, by time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeStream {
    /// Temporal property updates.
    Props,
    /// Additions of the node's edges, from its edge log.
    EdgeAdditions,
    /// Deletions of the node's edges, from its edge log.
    EdgeDeletions,
}

impl NodeStream {
    pub const ALL: [NodeStream; 3] = [Self::Props, Self::EdgeAdditions, Self::EdgeDeletions];

    /// The stream's place in [`Self::ALL`].
    pub fn index(self) -> usize {
        self as usize
    }
}

/// Which of an edge's updates a question is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeUpdates {
    Additions,
    Deletions,
    Any,
}

/// A time question about a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowQuery {
    /// The rows with an update in the range: a window.
    In(Range<EventTime>),
    /// The rows with an update before the time: a cumulative question.
    Before(EventTime),
}

impl RowQuery {
    /// The times whose updates answer the question.
    pub fn range(&self) -> Range<EventTime> {
        match self {
            RowQuery::In(range) => range.clone(),
            RowQuery::Before(t) => EventTime::MIN..*t,
        }
    }
}

/// A node segment's time index.
pub trait NodeIndexRows: Send + Sync {
    /// The layers the segment holds, the static layer included.
    fn num_layers(&self) -> usize;

    /// The positions with an event of `stream` in `layer` that answers `query`.
    fn node_rows(&self, stream: NodeStream, layer: LayerId, query: &RowQuery) -> WindowRows;
}

/// An edge segment's time index.
pub trait EdgeIndexRows: Send + Sync {
    /// The layers the segment holds, the static layer included.
    fn num_layers(&self) -> usize;

    /// The positions with an update of kind `updates` in `layer` that answers `query`.
    fn edge_rows(&self, updates: EdgeUpdates, layer: LayerId, query: &RowQuery) -> WindowRows;

    /// The positions live in `layer` at `t`: their last update before `t` is an addition.
    fn edges_live(&self, layer: LayerId, t: EventTime) -> WindowRows;
}

/// One source's answers about edge liveness at a time: its rows with an addition and with a
/// deletion before it, and the rows live by its own updates alone.
#[derive(Debug, Clone, Default)]
pub struct LiveSource {
    pub added: WindowRows,
    pub deleted: WindowRows,
    pub live: WindowRows,
}

impl LiveSource {
    /// A source whose only liveness answer is its additions and deletions: a row with an
    /// addition and no deletion is live, one with both may be.
    pub fn from_updates(added: WindowRows, deleted: WindowRows) -> Self {
        let sure = &added.sure - &deleted.any();
        let maybe = added.any() - &sure;
        Self {
            live: WindowRows { sure, maybe },
            added,
            deleted,
        }
    }
}

/// A node head's answer for `stream`, exactly.
pub fn head_node_rows<T: HasRow>(
    head: &SegmentContainer<T>,
    stream: NodeStream,
    query: &RowQuery,
) -> WindowRows {
    let index = match stream {
        NodeStream::Props => ReverseIndex::PropUpdates,
        NodeStream::EdgeAdditions => ReverseIndex::EventAdditions,
        NodeStream::EdgeDeletions => ReverseIndex::NodeDeletions,
    };
    WindowRows::exact(head.rows_in(index, query.range()))
}

/// An edge head's answer for `updates`, exactly.
pub fn head_edge_rows<T: HasRow>(
    head: &SegmentContainer<T>,
    updates: EdgeUpdates,
    query: &RowQuery,
) -> WindowRows {
    let range = query.range();
    let rows = match updates {
        // an edge's additions are its property updates, its deletions its events
        EdgeUpdates::Additions => head.rows_in(ReverseIndex::PropUpdates, range),
        EdgeUpdates::Deletions => head.rows_in(ReverseIndex::Events, range),
        EdgeUpdates::Any => {
            head.rows_in(ReverseIndex::PropUpdates, range.clone())
                | head.rows_in(ReverseIndex::Events, range)
        }
    };
    WindowRows::exact(rows)
}

/// An edge head as a source of liveness at `t`: its additions and deletions before `t` are
/// exact, and a row with both is left to the check.
pub fn head_live_source<T: HasRow>(head: &SegmentContainer<T>, t: EventTime) -> LiveSource {
    let before = RowQuery::Before(t);
    LiveSource::from_updates(
        head_edge_rows(head, EdgeUpdates::Additions, &before),
        head_edge_rows(head, EdgeUpdates::Deletions, &before),
    )
}

/// Edge liveness at a time from the answers of every source that holds updates of a segment's
/// layer. Which of two sources' updates of a row comes last is unknown, so a source's liveness
/// decides only the rows no other source updated before the time. Across sources, a row with
/// an addition and no deletion anywhere is live whichever update is last.
pub fn combine_live(sources: impl IntoIterator<Item = LiveSource>) -> WindowRows {
    let mut seen = RoaringBitmap::new();
    let mut multi = RoaringBitmap::new();
    let mut added = WindowRows::default();
    let mut deleted = RoaringBitmap::new();
    let mut live = WindowRows::default();
    for source in sources {
        let touched = source.added.any() | source.deleted.any();
        multi |= &seen & &touched;
        seen |= touched;
        deleted |= source.deleted.any();
        added |= source.added;
        live |= source.live;
    }
    let sure = (&added.sure - &deleted) | (live.sure - &multi);
    let maybe = (live.maybe - &multi) | (multi & added.any());
    WindowRows { sure, maybe }.settled()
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

    /// Narrowing drops ids from both `sure` and `maybe`, so dropped `maybe` ids are never
    /// checked; ids past the narrowing set's segments are dropped too.
    #[test]
    fn narrowing_drops_ids_before_they_are_checked() {
        let answers = [rows(&[1], &[2, 3]), rows(&[0], &[1])];
        let mut bitmaps = WindowBitmaps::from_segments(4, answers.into_par_iter());
        let ids = |set: &SegmentedBitsetMut| set.clone().freeze().iter().collect::<Vec<_>>();
        let mut keys = SegmentedBitsetMut::empty(4);
        keys.insert(1);
        keys.insert(3);
        bitmaps.intersect_with(&keys);
        assert_eq!(ids(bitmaps.sure()), [1]);
        assert_eq!(ids(bitmaps.maybe()), [3]);

        let answers = [rows(&[1], &[2, 3]), rows(&[0], &[1])];
        let mut bitmaps = WindowBitmaps::from_segments(4, answers.into_par_iter());
        bitmaps.retain(|id| id != 1 && id != 3);
        assert_eq!(ids(bitmaps.sure()), [4]);
        assert_eq!(ids(bitmaps.maybe()), [2, 5]);
        let verified = bitmaps.verified(|id| id == 5);
        assert_eq!(verified.iter().collect::<Vec<_>>(), [4, 5]);
    }

    /// A source decides the rows only it updated; rows two sources updated are live when no
    /// source deleted them, and to be checked otherwise.
    #[test]
    fn combine_live_trusts_a_source_only_for_its_own_rows() {
        // row 0: added by a, deleted by b; row 1: added by both; row 2: added and deleted by a,
        // dead by a; row 3: added and deleted by a, live by a; row 4: deleted by b only
        let a = LiveSource {
            added: rows(&[0, 1, 2, 3], &[]),
            deleted: rows(&[2, 3], &[]),
            live: rows(&[0, 1, 3], &[]),
        };
        let b = LiveSource::from_updates(rows(&[1], &[]), rows(&[0, 4], &[]));
        assert_eq!(combine_live([a, b]), rows(&[1, 3], &[0]));
    }

    /// A row a source is unsure about stays unsure, and a source's `maybe` additions count as
    /// touching the row.
    #[test]
    fn combine_live_keeps_unsure_rows() {
        let a = LiveSource::from_updates(rows(&[], &[5]), rows(&[], &[]));
        let b = LiveSource::from_updates(rows(&[6], &[]), rows(&[], &[]));
        assert_eq!(combine_live([a.clone()]), rows(&[], &[5]));
        let c = LiveSource::from_updates(rows(&[5], &[]), rows(&[], &[5]));
        assert_eq!(combine_live([a, b, c]), rows(&[6], &[5]));
    }
}
