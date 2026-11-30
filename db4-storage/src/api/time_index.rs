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
