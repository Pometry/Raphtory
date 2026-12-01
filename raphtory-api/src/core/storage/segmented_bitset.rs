//! A set of ids as one bitmap per segment: id `i` is position `i % stride` of segment
//! `i / stride`, the layout of node and edge storage.

use roaring::RoaringBitmap;
use std::{fmt, ops::Range, sync::Arc};

/// A set of ids as one [`RoaringBitmap`] per segment of `stride` ids.
///
/// Cheap to clone. Ids keep their order: position `i` is the `i`-th smallest id. Two sets
/// over the same ids share a stride; combining sets of different strides is a bug and panics.
#[derive(Clone)]
pub struct SegmentedBitset {
    stride: usize,
    segments: Arc<[RoaringBitmap]>,
    /// `offsets[s]` ids lie in segments before `s`; one more entry than `segments`.
    offsets: Arc<[u64]>,
}

impl SegmentedBitset {
    /// Segment `s` of `segments` holds the positions of ids `s * stride..(s + 1) * stride`.
    pub fn new(stride: usize, segments: Vec<RoaringBitmap>) -> Self {
        assert!(stride > 0, "a segmented bitset needs a stride");
        assert!(stride <= 1 << 32, "a segment's positions are u32");
        debug_assert!(
            segments
                .iter()
                .all(|segment| segment.max().is_none_or(|max| (max as usize) < stride)),
            "a position is past the stride"
        );
        let mut offsets = Vec::with_capacity(segments.len() + 1);
        let mut total = 0;
        offsets.push(total);
        for segment in &segments {
            total += segment.len();
            offsets.push(total);
        }
        Self {
            stride,
            segments: segments.into(),
            offsets: offsets.into(),
        }
    }

    /// The set of `ids`, which must ascend.
    pub fn from_sorted(stride: usize, ids: impl IntoIterator<Item = usize>) -> Self {
        let mut segments: Vec<RoaringBitmap> = Vec::new();
        for id in ids {
            let segment = id / stride;
            if segments.len() <= segment {
                segments.resize_with(segment + 1, RoaringBitmap::new);
            }
            let pushed = segments[segment].try_push((id % stride) as u32);
            debug_assert!(pushed.is_ok(), "ids must ascend");
        }
        Self::new(stride, segments)
    }

    #[inline]
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// The per-segment bitmaps, by segment id.
    #[inline]
    pub fn segments(&self) -> &[RoaringBitmap] {
        &self.segments
    }

    /// The same allocation: one set handed around, not two equal ones.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.segments, &other.segments)
    }

    #[inline]
    pub fn len(&self) -> usize {
        *self.offsets.last().unwrap_or(&0) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn contains(&self, id: usize) -> bool {
        self.segments
            .get(id / self.stride)
            .is_some_and(|segment| segment.contains((id % self.stride) as u32))
    }

    /// The id at position `i`.
    pub fn select(&self, i: usize) -> Option<usize> {
        let segment = self.segment_of(i)?;
        let pos = self.segments[segment].select((i as u64 - self.offsets[segment]) as u32)?;
        Some(segment * self.stride + pos as usize)
    }

    /// The position of `id`, if it is in the set.
    pub fn rank(&self, id: usize) -> Option<usize> {
        let segment = id / self.stride;
        let pos = (id % self.stride) as u32;
        let bitmap = self.segments.get(segment)?;
        bitmap
            .contains(pos)
            .then(|| (self.offsets[segment] + bitmap.rank(pos) - 1) as usize)
    }

    /// The segment holding position `i`.
    fn segment_of(&self, i: usize) -> Option<usize> {
        if i >= self.len() {
            return None;
        }
        // the last segment whose first position is at or before `i`
        Some(self.offsets.partition_point(|&offset| offset <= i as u64) - 1)
    }

    /// Ascending.
    pub fn iter(&self) -> Iter<'_> {
        self.range(0..self.len())
    }

    /// The ids at positions `positions`, ascending.
    pub fn range(&self, positions: Range<usize>) -> Iter<'_> {
        let end = positions.end.min(self.len());
        Iter {
            set: self,
            start: positions.start.min(end),
            end,
            front: None,
            back: None,
        }
    }

    pub fn intersection(&self, other: &Self) -> Self {
        self.assert_stride(other);
        let segments = self.segments.iter().zip(other.segments.iter());
        Self::new(self.stride, segments.map(|(a, b)| a & b).collect())
    }

    pub fn union(&self, other: &Self) -> Self {
        self.assert_stride(other);
        let (long, short) = match self.segments.len() >= other.segments.len() {
            true => (self, other),
            false => (other, self),
        };
        let segments = long.segments.iter().enumerate().map(|(i, a)| match short.segments.get(i) {
            Some(b) => a | b,
            None => a.clone(),
        });
        Self::new(self.stride, segments.collect())
    }

    pub fn is_subset(&self, other: &Self) -> bool {
        self.assert_stride(other);
        self.segments.iter().enumerate().all(|(i, a)| match other.segments.get(i) {
            Some(b) => a.is_subset(b),
            None => a.is_empty(),
        })
    }

    /// The ids that pass `keep`.
    pub fn filter(&self, keep: impl Fn(usize) -> bool) -> Self {
        let segments = self.segments.iter().enumerate().map(|(i, segment)| {
            let start = i * self.stride;
            let kept = segment.iter().filter(|pos| keep(start + *pos as usize));
            RoaringBitmap::from_sorted_iter(kept).expect("a bitmap ascends")
        });
        Self::new(self.stride, segments.collect())
    }

    fn assert_stride(&self, other: &Self) {
        assert_eq!(
            self.stride, other.stride,
            "combining id sets of different strides"
        );
    }
}

impl PartialEq for SegmentedBitset {
    /// The same ids.
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.is_subset(other)
    }
}

impl fmt::Debug for SegmentedBitset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentedBitset")
            .field("stride", &self.stride)
            .field("len", &self.len())
            .finish()
    }
}

/// The ids at a range of positions of a [`SegmentedBitset`], from either end.
pub struct Iter<'a> {
    set: &'a SegmentedBitset,
    /// Positions not yet yielded from either end.
    start: usize,
    end: usize,
    /// The segment and bitmap walk at each end, placed on first use.
    front: Option<(usize, roaring::bitmap::Iter<'a>)>,
    back: Option<(usize, roaring::bitmap::Iter<'a>)>,
}

impl<'a> Iter<'a> {
    /// The walk of the segment holding position `at`, placed on it.
    fn walk(set: &'a SegmentedBitset, at: usize, back: bool) -> (usize, roaring::bitmap::Iter<'a>) {
        let segment = set.segment_of(at).expect("the position is in the set");
        let bitmap = &set.segments[segment];
        let pos = bitmap
            .select((at as u64 - set.offsets[segment]) as u32)
            .expect("the position is in the segment");
        let mut iter = bitmap.iter();
        match back {
            false => iter.advance_to(pos),
            true => iter.advance_back_to(pos),
        }
        (segment, iter)
    }

    /// The positions left, for splitting.
    pub fn positions(&self) -> Range<usize> {
        self.start..self.end
    }
}

impl Iterator for Iter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        if self.start >= self.end {
            return None;
        }
        let set = self.set;
        let (segment, iter) = self
            .front
            .get_or_insert_with(|| Iter::walk(set, self.start, false));
        self.start += 1;
        loop {
            if let Some(pos) = iter.next() {
                return Some(*segment * set.stride + pos as usize);
            }
            *segment += 1;
            *iter = set.segments[*segment].iter();
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.end - self.start;
        (len, Some(len))
    }
}

impl DoubleEndedIterator for Iter<'_> {
    fn next_back(&mut self) -> Option<usize> {
        if self.start >= self.end {
            return None;
        }
        let set = self.set;
        let (segment, iter) = self
            .back
            .get_or_insert_with(|| Iter::walk(set, self.end - 1, true));
        self.end -= 1;
        loop {
            if let Some(pos) = iter.next_back() {
                return Some(*segment * set.stride + pos as usize);
            }
            *segment -= 1;
            *iter = set.segments[*segment].iter();
        }
    }
}

impl ExactSizeIterator for Iter<'_> {}

impl std::iter::FusedIterator for Iter<'_> {}

#[cfg(test)]
mod test {
    use super::*;
    use proptest::{collection::btree_set, prelude::*};
    use std::collections::BTreeSet;

    /// Strides from one id per segment to every `u32` position, so ids pass `u32`.
    fn sets() -> impl Strategy<Value = (usize, BTreeSet<usize>)> {
        prop_oneof![Just(1usize), 1usize..64, Just(1usize << 32)].prop_flat_map(|stride| {
            let span = (stride * 6).min(1 << 40);
            // ids clustered in a few segments, some empty in between
            (Just(stride), btree_set(0..span, 0..60))
        })
    }

    fn pair() -> impl Strategy<Value = (usize, BTreeSet<usize>, BTreeSet<usize>)> {
        sets().prop_flat_map(|(stride, a)| {
            let span = (stride * 6).min(1 << 40);
            (Just(stride), Just(a), btree_set(0..span, 0..60))
        })
    }

    fn set(stride: usize, ids: &BTreeSet<usize>) -> SegmentedBitset {
        SegmentedBitset::from_sorted(stride, ids.iter().copied())
    }

    proptest! {
        #[test]
        fn positions_and_ids_match_the_model((stride, ids) in sets()) {
            let bitset = set(stride, &ids);
            let model: Vec<usize> = ids.iter().copied().collect();
            prop_assert_eq!(bitset.len(), model.len());
            prop_assert_eq!(bitset.iter().collect::<Vec<_>>(), model.clone());
            prop_assert_eq!(bitset.iter().rev().collect::<Vec<_>>(), model.iter().rev().copied().collect::<Vec<_>>());
            for (i, id) in model.iter().enumerate() {
                prop_assert_eq!(bitset.select(i), Some(*id));
                prop_assert_eq!(bitset.rank(*id), Some(i));
                prop_assert!(bitset.contains(*id));
                prop_assert!(!bitset.contains(*id + 1) || ids.contains(&(*id + 1)));
                prop_assert_eq!(bitset.rank(*id + 1).is_some(), ids.contains(&(*id + 1)));
            }
            prop_assert_eq!(bitset.select(model.len()), None);
        }

        #[test]
        fn ranges_from_both_ends_match_the_model(
            (stride, ids) in sets(),
            cut in any::<prop::sample::Index>(),
            split in any::<prop::sample::Index>(),
        ) {
            let bitset = set(stride, &ids);
            let model: Vec<usize> = ids.iter().copied().collect();
            let end = cut.index(model.len() + 1);
            let start = split.index(end + 1);
            prop_assert_eq!(bitset.range(start..end).collect::<Vec<_>>(), model[start..end].to_vec());
            // fronts and backs meeting in the middle
            let mut iter = bitset.range(start..end);
            let mut front = Vec::new();
            let mut back = Vec::new();
            loop {
                match (iter.next(), iter.next_back()) {
                    (Some(a), Some(b)) => { front.push(a); back.push(b); }
                    (Some(a), None) => { front.push(a); break; }
                    (None, _) => break,
                }
            }
            front.extend(back.into_iter().rev());
            prop_assert_eq!(front, model[start..end].to_vec());
        }

        #[test]
        fn set_operations_match_the_model((stride, a, b) in pair()) {
            let (x, y) = (set(stride, &a), set(stride, &b));
            let both: Vec<usize> = a.intersection(&b).copied().collect();
            let either: Vec<usize> = a.union(&b).copied().collect();
            prop_assert_eq!(x.intersection(&y).iter().collect::<Vec<_>>(), both);
            prop_assert_eq!(x.union(&y).iter().collect::<Vec<_>>(), either);
            prop_assert_eq!(x.is_subset(&y), a.is_subset(&b));
            prop_assert!(x.intersection(&y).is_subset(&x));
            prop_assert_eq!(x == y, a == b);
            let odd: Vec<usize> = a.iter().copied().filter(|id| id % 2 == 1).collect();
            prop_assert_eq!(x.filter(|id| id % 2 == 1).iter().collect::<Vec<_>>(), odd);
        }
    }

    #[test]
    fn clones_share_their_bitmaps() {
        let a = SegmentedBitset::from_sorted(4, [1, 5, 9]);
        assert!(a.ptr_eq(&a.clone()));
        assert!(!a.ptr_eq(&SegmentedBitset::from_sorted(4, [1, 5, 9])));
    }

    #[test]
    #[should_panic(expected = "different strides")]
    fn different_strides_do_not_combine() {
        let a = SegmentedBitset::from_sorted(4, [1]);
        let b = SegmentedBitset::from_sorted(8, [1]);
        a.intersection(&b);
    }
}
