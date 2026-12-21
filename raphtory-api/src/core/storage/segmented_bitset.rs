//! A set of ids as one bitmap per segment: id `i` is position `i % stride` of segment
//! `i / stride`, the layout of node and edge storage.

use roaring::RoaringBitmap;
use std::{fmt, ops::Range, sync::Arc};

/// A set of ids as one [`RoaringBitmap`] per segment of `stride` ids.
///
/// Ids keep their order: position `i` is the `i`-th smallest id. Two sets over the same ids
/// share a stride; combining sets of different strides is a bug and panics.
///
/// `S` is the storage. [`SegmentedBitsetMut`] (`Vec` storage) is a set being built: ids go
/// straight into their segment. [`freeze`](SegmentedBitset::freeze) turns it into the shared,
/// cheap-to-clone [`Frozen`] form, which alone knows positions.
#[derive(Clone)]
pub struct SegmentedBitset<S = Frozen> {
    stride: usize,
    segments: S,
}

/// A set being built.
pub type SegmentedBitsetMut = SegmentedBitset<Vec<RoaringBitmap>>;

/// The storage of a [`SegmentedBitset`]: one bitmap per segment, by segment id.
pub trait Segments: AsRef<[RoaringBitmap]> {
    /// Ids in the set.
    fn count(&self) -> usize {
        self.as_ref()
            .iter()
            .map(|segment| segment.len() as usize)
            .sum()
    }
}

impl Segments for Vec<RoaringBitmap> {}

/// Shared segments, with the number of ids before each one.
#[derive(Clone)]
pub struct Frozen {
    segments: Arc<[RoaringBitmap]>,
    /// `offsets[s]` ids lie in segments before `s`; one more entry than `segments`.
    offsets: Arc<[u64]>,
}

impl AsRef<[RoaringBitmap]> for Frozen {
    fn as_ref(&self) -> &[RoaringBitmap] {
        &self.segments
    }
}

impl Segments for Frozen {
    fn count(&self) -> usize {
        *self.offsets.last().unwrap_or(&0) as usize
    }
}

/// Either form.
impl<S: Segments> SegmentedBitset<S> {
    #[inline]
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// The per-segment bitmaps, by segment id.
    #[inline]
    pub fn segments(&self) -> &[RoaringBitmap] {
        self.segments.as_ref()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.segments.count()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.segments().iter().all(RoaringBitmap::is_empty)
    }

    #[inline]
    pub fn contains(&self, id: usize) -> bool {
        self.segments()
            .get(id / self.stride)
            .is_some_and(|segment| segment.contains((id % self.stride) as u32))
    }

    pub fn is_subset<T: Segments>(&self, other: &SegmentedBitset<T>) -> bool {
        self.assert_stride(other.stride);
        let others = other.segments();
        self.segments()
            .iter()
            .enumerate()
            .all(|(i, a)| match others.get(i) {
                Some(b) => a.is_subset(b),
                None => a.is_empty(),
            })
    }

    fn assert_stride(&self, other: usize) {
        assert_eq!(self.stride, other, "combining id sets of different strides");
    }
}

/// A set being built.
impl SegmentedBitset<Vec<RoaringBitmap>> {
    /// The empty set.
    pub fn empty(stride: usize) -> Self {
        Self::from_segments(stride, Vec::new())
    }

    /// Segment `s` of `segments` holds the positions of ids `s * stride..(s + 1) * stride`.
    pub fn from_segments(stride: usize, segments: Vec<RoaringBitmap>) -> Self {
        assert!(stride > 0, "a segmented bitset needs a stride");
        assert!(stride <= 1 << 32, "a segment's positions are u32");
        debug_assert!(
            segments
                .iter()
                .all(|segment| segment.max().is_none_or(|max| (max as usize) < stride)),
            "a position is past the stride"
        );
        Self { stride, segments }
    }

    /// Adds `id` to its segment; a cheap append while ids ascend within a segment.
    pub fn insert(&mut self, id: usize) {
        let segment = id / self.stride;
        if self.segments.len() <= segment {
            self.segments.resize_with(segment + 1, RoaringBitmap::new);
        }
        let bitmap = &mut self.segments[segment];
        let pos = (id % self.stride) as u32;
        if bitmap.try_push(pos).is_err() {
            bitmap.insert(pos);
        }
    }

    /// Adds every id of `other`.
    pub fn union_with<T: Segments>(&mut self, other: &SegmentedBitset<T>) {
        self.assert_stride(other.stride);
        let others = other.segments();
        if self.segments.len() < others.len() {
            self.segments.resize_with(others.len(), RoaringBitmap::new);
        }
        for (segment, other) in self.segments.iter_mut().zip(others) {
            *segment |= other;
        }
    }

    /// The bitmaps, to change in place.
    pub fn segments_mut(&mut self) -> &mut [RoaringBitmap] {
        &mut self.segments
    }

    /// The finished set, with positions.
    pub fn freeze(self) -> SegmentedBitset {
        let mut offsets = Vec::with_capacity(self.segments.len() + 1);
        let mut total = 0;
        offsets.push(total);
        for segment in &self.segments {
            total += segment.len();
            offsets.push(total);
        }
        SegmentedBitset {
            stride: self.stride,
            segments: Frozen {
                segments: self.segments.into(),
                offsets: offsets.into(),
            },
        }
    }
}

/// A finished set: shared, with positions.
impl SegmentedBitset<Frozen> {
    /// Segment `s` of `segments` holds the positions of ids `s * stride..(s + 1) * stride`.
    pub fn new_frozen(stride: usize, segments: Vec<RoaringBitmap>) -> Self {
        SegmentedBitsetMut::from_segments(stride, segments).freeze()
    }

    pub fn empty_frozen(stride: usize) -> Self {
        Self::new_frozen(stride, Vec::new())
    }

    /// The set of `ids`, which must ascend.
    pub fn frozen_from_sorted(stride: usize, ids: impl IntoIterator<Item = usize>) -> Self {
        let mut set = SegmentedBitsetMut::empty(stride);
        let mut last = None;
        for id in ids {
            debug_assert!(last.is_none_or(|last| last < id), "ids must ascend");
            last = Some(id);
            set.insert(id);
        }
        set.freeze()
    }

    /// The same allocation: one set handed around, not two equal ones.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.segments.segments, &other.segments.segments)
    }

    /// The id at position `i`.
    pub fn select(&self, i: usize) -> Option<usize> {
        let segment = self.segment_of(i)?;
        let offsets = &self.segments.offsets;
        let pos = self.segments()[segment].select((i as u64 - offsets[segment]) as u32)?;
        Some(segment * self.stride + pos as usize)
    }

    /// The position of `id`, if it is in the set.
    pub fn rank(&self, id: usize) -> Option<usize> {
        let segment = id / self.stride;
        let pos = (id % self.stride) as u32;
        let bitmap = self.segments().get(segment)?;
        bitmap
            .contains(pos)
            .then(|| (self.segments.offsets[segment] + bitmap.rank(pos) - 1) as usize)
    }

    /// The segment holding position `i`.
    fn segment_of(&self, i: usize) -> Option<usize> {
        if i >= self.len() {
            return None;
        }
        // the last segment whose first position is at or before `i`
        let offsets = &self.segments.offsets;
        Some(offsets.partition_point(|&offset| offset <= i as u64) - 1)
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
        self.assert_stride(other.stride);
        let segments = self.segments().iter().zip(other.segments());
        Self::new_frozen(self.stride, segments.map(|(a, b)| a & b).collect())
    }

    pub fn union(&self, other: &Self) -> Self {
        let mut set = SegmentedBitsetMut::from_segments(self.stride, self.segments().to_vec());
        set.union_with(other);
        set.freeze()
    }

    /// The ids that pass `keep`.
    pub fn filter(&self, keep: impl Fn(usize) -> bool) -> Self {
        let segments = self.segments().iter().enumerate().map(|(i, segment)| {
            let start = i * self.stride;
            let kept = segment.iter().filter(|pos| keep(start + *pos as usize));
            RoaringBitmap::from_sorted_iter(kept).expect("a bitmap ascends")
        });
        Self::new_frozen(self.stride, segments.collect())
    }
}

impl<S: Segments, T: Segments> PartialEq<SegmentedBitset<T>> for SegmentedBitset<S> {
    /// The same ids.
    fn eq(&self, other: &SegmentedBitset<T>) -> bool {
        self.len() == other.len() && self.is_subset(other)
    }
}

impl<S: Segments> fmt::Debug for SegmentedBitset<S> {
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
        let bitmap = &set.segments()[segment];
        let pos = bitmap
            .select((at as u64 - set.segments.offsets[segment]) as u32)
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
            *iter = set.segments()[*segment].iter();
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.end - self.start;
        (len, Some(len))
    }

    fn count(self) -> usize {
        self.end - self.start
    }

    fn last(mut self) -> Option<usize> {
        self.next_back()
    }

    /// Jumps by position: the walk is placed afresh, not stepped `n` times.
    fn nth(&mut self, n: usize) -> Option<usize> {
        if n == 0 {
            return self.next();
        }
        if n >= self.end - self.start {
            self.start = self.end;
            return None;
        }
        self.start += n;
        self.front = None;
        self.next()
    }
}

impl DoubleEndedIterator for Iter<'_> {
    /// Jumps by position: the walk is placed afresh, not stepped `n` times.
    fn nth_back(&mut self, n: usize) -> Option<usize> {
        if n == 0 {
            return self.next_back();
        }
        if n >= self.end - self.start {
            self.end = self.start;
            return None;
        }
        self.end -= n;
        self.back = None;
        self.next_back()
    }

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
            *iter = set.segments()[*segment].iter();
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
        SegmentedBitset::frozen_from_sorted(stride, ids.iter().copied())
    }

    #[test]
    fn positions_and_ids_match_the_model() {
        proptest!(|((stride, ids) in sets())| {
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
        });
    }

    #[test]
    fn ranges_from_both_ends_match_the_model() {
        proptest!(|(
            (stride, ids) in sets(),
            cut in any::<prop::sample::Index>(),
            split in any::<prop::sample::Index>(),
        )| {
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
        });
    }

    /// `nth` and `nth_back` jump, mixed with steps from either end, as a slice iterator does.
    #[test]
    fn jumps_match_the_model() {
        proptest!(|(
            (stride, ids) in sets(),
            moves in prop::collection::vec((any::<bool>(), 0usize..8), 0..20),
        )| {
            let bitset = set(stride, &ids);
            let model: Vec<usize> = ids.iter().copied().collect();
            let mut iter = bitset.iter();
            let mut expected = model.iter().copied();
            for (back, n) in moves {
                prop_assert_eq!(iter.len(), expected.len());
                match back {
                    false => prop_assert_eq!(iter.nth(n), expected.nth(n)),
                    true => prop_assert_eq!(iter.nth_back(n), expected.nth_back(n)),
                }
            }
            prop_assert_eq!(iter.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
            prop_assert_eq!(bitset.iter().count(), model.len());
            prop_assert_eq!(bitset.iter().last(), model.last().copied());
        });
    }

    #[test]
    fn set_operations_match_the_model() {
        proptest!(|((stride, a, b) in pair())| {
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
        });
    }

    /// A set built by inserting ids in any order, and by merging sets, holds exactly
    /// those ids, and freezes to the set built from them sorted.
    #[test]
    fn built_sets_match_the_model() {
        proptest!(|(
            (stride, a, b) in pair(),
            order in any::<prop::sample::Index>(),
        )| {
            let mut ids: Vec<usize> = a.iter().copied().collect();
            // some other order than ascending
            let turn = order.index(ids.len().max(1)) % ids.len().max(1);
            ids.rotate_left(turn);
            ids.reverse();
            let mut built = SegmentedBitsetMut::empty(stride);
            for id in &ids {
                built.insert(*id);
                built.insert(*id);
            }
            prop_assert_eq!(built.len(), a.len());
            for id in &a {
                prop_assert!(built.contains(*id));
            }
            prop_assert!(built.is_subset(&set(stride, &a)));
            prop_assert_eq!(built.clone().freeze().iter().collect::<Vec<_>>(), a.iter().copied().collect::<Vec<_>>());

            let mut merged = built.clone();
            merged.union_with(&set(stride, &b));
            let either: Vec<usize> = a.union(&b).copied().collect();
            prop_assert_eq!(merged.len(), either.len());
            prop_assert_eq!(merged.freeze().iter().collect::<Vec<_>>(), either);
            let mut empty = SegmentedBitsetMut::empty(stride);
            empty.union_with(&built);
            prop_assert_eq!(empty, built);
        });
    }

    #[test]
    fn clones_share_their_bitmaps() {
        let a = SegmentedBitset::frozen_from_sorted(4, [1, 5, 9]);
        assert!(a.ptr_eq(&a.clone()));
        assert!(!a.ptr_eq(&SegmentedBitset::frozen_from_sorted(4, [1, 5, 9])));
    }

    #[test]
    #[should_panic(expected = "different strides")]
    fn different_strides_do_not_combine() {
        let a = SegmentedBitset::frozen_from_sorted(4, [1]);
        let b = SegmentedBitset::frozen_from_sorted(8, [1]);
        a.intersection(&b);
    }
}
