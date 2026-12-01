use crate::segments::{HasRow, SegmentContainer};
use raphtory_api::core::entities::{LayerId, LayerIds};
use roaring::{RoaringBitmap, RoaringTreemap};

/// Id set as per-segment bitmaps; segment `i` holds ids `i * stride..(i + 1) * stride`.
#[derive(Debug, Clone, Default)]
pub struct SegmentBitmaps {
    pub stride: usize,
    pub segments: Vec<RoaringBitmap>,
}

impl SegmentBitmaps {
    pub fn contains(&self, id: usize) -> bool {
        self.segments
            .get(id / self.stride)
            .is_some_and(|segment| segment.contains((id % self.stride) as u32))
    }

    pub fn len(&self) -> usize {
        self.segments.iter().map(|s| s.len() as usize).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.segments.iter().all(|s| s.is_empty())
    }

    /// The same ids as one bitmap over the whole id space.
    pub fn to_treemap(&self) -> RoaringTreemap {
        RoaringTreemap::from_sorted_iter(self.iter().map(|id| id as u64))
            .expect("segment ids are ascending")
    }

    /// Ascending.
    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.segments
            .iter()
            .enumerate()
            .flat_map(move |(i, segment)| {
                segment
                    .iter()
                    .map(move |pos| i * self.stride + pos as usize)
            })
    }
}

/// A window `[start, end)` by timestamp over `layers`.
#[derive(Debug, Clone, Copy)]
pub struct TimeWindow<'a> {
    pub persistent: bool,
    pub start: i64,
    pub end: i64,
    pub layers: &'a LayerIds,
}

/// A segment's answer for a window, as positions in that segment: `sure` are in the window,
/// nothing outside `sure ∪ maybe` is, and the two are disjoint.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowRows {
    pub sure: RoaringBitmap,
    pub maybe: RoaringBitmap,
}

impl WindowRows {
    /// Every row of a segment of `len` rows, to be checked.
    fn all(len: u32) -> Self {
        let mut maybe = RoaringBitmap::new();
        maybe.insert_range(0..len);
        Self {
            sure: RoaringBitmap::new(),
            maybe,
        }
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

impl TimeWindow<'_> {
    /// The answer of a segment with `count` layers and `len` rows. `layer(layer, act, prop)`
    /// answers one layer of [`layer_plan`], `None` when a part of it has no index: then every
    /// row is checked.
    pub fn segment_rows(
        &self,
        nodes: bool,
        count: usize,
        len: u32,
        layer: impl Fn(usize, bool, bool) -> Option<WindowRows>,
    ) -> WindowRows {
        let unsure = self.start == self.end || self.layers.is_none();
        layer_plan(self.layers, count, nodes)
            .try_fold(WindowRows::default(), |mut rows, (id, act, prop)| {
                let found = layer(id, act, prop)?;
                rows.sure |= found.sure;
                rows.maybe |= found.maybe;
                Some(rows)
            })
            .map_or_else(|| WindowRows::all(len), |rows| rows.settle(unsure))
    }

    /// One layer's answer from its `parts` (`None`: a part without an index) and its rows in
    /// `heads`, the mutable and frozen heads. `props` and `events` pick the heads' reverse time
    /// indexes.
    pub fn layer_rows<'a, T: HasRow + 'a>(
        &self,
        parts: impl IntoIterator<Item = Option<PartAnswer>>,
        heads: impl IntoIterator<Item = &'a SegmentContainer<T>>,
        props: bool,
        events: bool,
    ) -> Option<WindowRows> {
        let head = self.head_rows(heads, props, events);
        let mut rows = LayerRows::new(self.persistent, &head.maybe);
        for part in parts {
            rows.add(part?);
        }
        let mut rows = rows.finish();
        rows.sure |= head.sure;
        rows.maybe -= &rows.sure;
        Some(rows)
    }

    /// Rows of `heads` updated in the window. Rows at a bound time are `maybe`: event ids
    /// decide them. Persistent windows also read updates before the start, which may decide
    /// a row, and so are all `maybe`.
    fn head_rows<'a, T: HasRow + 'a>(
        &self,
        heads: impl IntoIterator<Item = &'a SegmentContainer<T>>,
        props: bool,
        events: bool,
    ) -> WindowRows {
        let from = if self.persistent {
            i64::MIN
        } else {
            self.start
        };
        let mut rows = WindowRows::default();
        let updates = heads
            .into_iter()
            .flat_map(|head| head.updated_in(props, events, from..=self.end));
        for (pos, t) in updates {
            if self.persistent || t == self.start || t == self.end {
                rows.maybe.insert(pos.0);
            } else {
                rows.sure.insert(pos.0);
            }
        }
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

/// Union of [`combine_layer`] answers over the layers of [`layer_plan`].
/// `unsure` (`start == end` or no layers): nothing is sure.
pub fn combine_layers(layers: impl IntoIterator<Item = WindowRows>, unsure: bool) -> WindowRows {
    let rows = layers
        .into_iter()
        .fold(WindowRows::default(), |mut rows, layer| {
            rows.sure |= layer.sure;
            rows.maybe |= layer.maybe;
            rows
        });
    rows.settle(unsure)
}

/// `(layer, use ACT, use PROP)` for a node or edge segment of a graph with `count` layers.
pub fn layer_plan(
    layers: &LayerIds,
    count: usize,
    nodes: bool,
) -> impl Iterator<Item = (usize, bool, bool)> + '_ {
    // node history always reads static layer 0; `All` edge layers start at 1
    let all = matches!(layers, LayerIds::All);
    (0..count)
        .map(move |layer| {
            let picked = layers.contains(&LayerId(layer));
            if nodes {
                (layer, picked, picked || layer == 0)
            } else {
                (layer, picked && !(all && layer == 0), false)
            }
        })
        .filter(|(_, act, prop)| *act || *prop)
}

/// `sure_*` are in the window, nothing outside `sure_* ∪ maybe_*` is; the two are disjoint.
#[derive(Debug, Clone, Default)]
pub struct WindowCandidates {
    pub sure_nodes: SegmentBitmaps,
    pub maybe_nodes: SegmentBitmaps,
    pub sure_edges: SegmentBitmaps,
    pub maybe_edges: SegmentBitmaps,
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::{collection::vec, prelude::*};

    fn bitmaps(stride: usize, segments: Vec<Vec<u32>>) -> SegmentBitmaps {
        let segments = segments
            .into_iter()
            .map(|positions| positions.into_iter().map(|p| p % stride as u32).collect())
            .collect();
        SegmentBitmaps { stride, segments }
    }

    proptest! {
        #[test]
        fn treemap_holds_the_same_ids(
            stride in 1usize..1 << 20,
            segments in vec(vec(any::<u32>(), 0..40), 0..8),
        ) {
            let bitmaps = bitmaps(stride, segments);
            let treemap = bitmaps.to_treemap();
            let expected: Vec<u64> = bitmaps.iter().map(|id| id as u64).collect();
            prop_assert_eq!(treemap.iter().collect::<Vec<_>>(), expected);
            prop_assert_eq!(treemap.len() as usize, bitmaps.len());
        }
    }

    #[test]
    fn treemap_holds_ids_past_u32() {
        // segment 2 starts at 2^32
        let bitmaps = bitmaps(1 << 31, vec![vec![0, 7], vec![], vec![1, 5]]);
        let treemap = bitmaps.to_treemap();
        assert_eq!(
            treemap.iter().collect::<Vec<_>>(),
            vec![0, 7, (1 << 32) + 1, (1 << 32) + 5]
        );
    }
}
