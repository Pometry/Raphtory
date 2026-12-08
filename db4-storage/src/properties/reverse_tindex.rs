use crate::LocalPOS;
use either::Either;
use raphtory_api::core::storage::sorted_vec_map::SVM;
use raphtory_core::storage::timeindex::EventTime;
use std::{collections::BTreeMap, ops::Range};

/// Online writes flip a [`ReverseTIndex`] past this many entries to a `BTreeMap`, so an
/// out-of-order insert stops costing a shift of the whole vector.
const REVERSE_TINDEX_BTREE_CUTOFF: usize = 128;

pub type Entry = (EventTime, LocalPOS);

/// Reverse time index: the positions updated at each time, ordered by `(time, position)`, each
/// with a value `V` (what the update was, where the position alone does not say). One time can
/// map to several positions; a repeated `(time, position)` keeps the last value written, as the
/// position's own cell does.
///
/// Bulk loads append to the vector without ordering it ([`Self::push_unsorted`]) and order it
/// once ([`Self::sort_dedup`]), so it stays a vector however large it grows. Online writes keep
/// it ordered ([`Self::insert`]) and flip it to a `BTreeMap` once it is past the cutoff.
#[derive(Debug)]
pub enum ReverseTIndex<V = ()> {
    Svm(SVM<Entry, V>),
    BTree(BTreeMap<Entry, V>),
}

impl<V> Default for ReverseTIndex<V> {
    fn default() -> Self {
        Self::Svm(SVM::new())
    }
}

impl<V> ReverseTIndex<V> {
    /// Online insert: keeps the index ordered.
    pub fn insert(&mut self, t: EventTime, pos: LocalPOS, value: V) {
        match self {
            Self::Svm(svm) if svm.len() < REVERSE_TINDEX_BTREE_CUTOFF => {
                svm.insert((t, pos), value);
            }
            Self::Svm(svm) => {
                let mut map: BTreeMap<Entry, V> = std::mem::take(svm).into_iter().collect();
                map.insert((t, pos), value);
                *self = Self::BTree(map);
            }
            Self::BTree(map) => {
                map.insert((t, pos), value);
            }
        }
    }

    /// Bulk-load insert: appends without ordering; [`Self::sort_dedup`] must run before the
    /// index is read.
    #[inline]
    pub fn push_unsorted(&mut self, t: EventTime, pos: LocalPOS, value: V) {
        match self {
            Self::Svm(svm) => svm.push_unsorted((t, pos), value),
            Self::BTree(map) => {
                map.insert((t, pos), value);
            }
        }
    }

    /// Orders an index filled with [`Self::push_unsorted`] and drops repeated entries,
    /// keeping the last value pushed for each.
    pub fn sort_dedup(&mut self) {
        if let Self::Svm(svm) = self {
            svm.sort_dedup();
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Svm(svm) => svm.len(),
            Self::BTree(map) => map.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The `(time, position)` entries within `range` with their values, in order; none when
    /// `range` is empty or inverted.
    pub fn range(&self, range: Range<Entry>) -> impl DoubleEndedIterator<Item = (&Entry, &V)> {
        // an inverted range would panic in both the slice and `BTreeMap::range`
        let range = range.start..range.end.max(range.start);
        match self {
            Self::Svm(svm) => {
                let entries = svm.as_slice();
                let start = entries.partition_point(|(e, _)| *e < range.start);
                let end = entries.partition_point(|(e, _)| *e < range.end);
                Either::Left(entries[start..end].iter().map(|(e, v)| (e, v)))
            }
            Self::BTree(map) => Either::Right(map.range(range).map(|(e, v)| (e, v))),
        }
    }

    /// The `(time, position)` entries within `range` with their values, newest first.
    pub fn range_rev(&self, range: Range<Entry>) -> impl Iterator<Item = (&Entry, &V)> {
        self.range(range).rev()
    }

    /// Every entry with its value, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&Entry, &V)> {
        match self {
            Self::Svm(svm) => Either::Left(svm.as_slice().iter().map(|(e, v)| (e, v))),
            Self::BTree(map) => Either::Right(map.iter()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(t: i64) -> EventTime {
        EventTime(t, 0)
    }

    fn p(pos: u32) -> LocalPOS {
        LocalPOS(pos)
    }

    fn all<V: Copy>(index: &ReverseTIndex<V>) -> Vec<(Entry, V)> {
        index.iter().map(|(e, v)| (*e, *v)).collect()
    }

    #[test]
    fn keeps_several_positions_at_one_time() {
        let mut index = ReverseTIndex::default();
        index.insert(t(5), p(2), 'a');
        index.insert(t(5), p(1), 'b');
        index.insert(t(5), p(2), 'c');
        assert_eq!(all(&index), vec![((t(5), p(1)), 'b'), ((t(5), p(2)), 'c')]);
    }

    #[test]
    fn bulk_appends_match_online_inserts_and_stay_a_vector() {
        // repeats of an entry carry different values: the last one written stays
        let entries: Vec<(Entry, u32)> = (0..1000u32)
            .rev()
            .map(|i| ((t((i % 300) as i64), p(i % 7)), i))
            .collect();
        let mut online = ReverseTIndex::default();
        let mut bulk = ReverseTIndex::default();
        for &((time, pos), value) in &entries {
            online.insert(time, pos, value);
            bulk.push_unsorted(time, pos, value);
        }
        bulk.sort_dedup();
        assert!(matches!(online, ReverseTIndex::BTree(_)));
        assert!(matches!(bulk, ReverseTIndex::Svm(_)));
        assert_eq!(all(&bulk), all(&online));
        assert_eq!(bulk.len(), online.len());
    }

    #[test]
    fn online_insert_past_cutoff_flips_a_sorted_bulk_vector() {
        let mut index = ReverseTIndex::default();
        for i in (0..200u32).rev() {
            index.push_unsorted(t(i as i64), p(i), ());
        }
        index.sort_dedup();
        index.insert(t(50), p(999), ());
        assert!(matches!(index, ReverseTIndex::BTree(_)));
        assert_eq!(index.len(), 201);
        let at_50: Vec<_> = index
            .range((t(50), p(0))..(t(51), p(0)))
            .map(|(e, _)| *e)
            .collect();
        assert_eq!(at_50, vec![(t(50), p(50)), (t(50), p(999))]);
    }

    #[test]
    fn range_is_half_open_in_both_variants() {
        let mut svm = ReverseTIndex::default();
        let mut btree = ReverseTIndex::BTree(BTreeMap::new());
        for i in 0..10u32 {
            svm.insert(t(i as i64), p(0), ());
            btree.insert(t(i as i64), p(0), ());
        }
        for index in [&svm, &btree] {
            let got: Vec<_> = index
                .range((t(2), p(0))..(t(4), p(0)))
                .map(|(e, _)| e.0.0)
                .collect();
            assert_eq!(got, vec![2, 3]);
            assert_eq!(index.range((t(4), p(0))..(t(2), p(0))).count(), 0);
            assert_eq!(index.range((t(4), p(0))..(t(4), p(0))).count(), 0);
        }
    }
}
