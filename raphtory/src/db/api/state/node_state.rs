use crate::{
    core::entities::{nodes::node_ref::AsNodeRef, VID},
    db::{
        api::{
            state::{
                node_state_ops::{NodeStateOps, ToOwnedValue},
                ops::Const,
            },
            view::{
                history::{
                    compose_history_from_items, CompositeHistory, History, HistoryDateTime,
                    HistoryEventId, HistoryTimestamp,
                },
                internal::{FilterOps, NodeList},
                DynamicGraph, IntoDynBoxed, IntoDynamic,
            },
        },
        graph::{node::NodeView, nodes::Nodes},
    },
    errors::GraphError,
    prelude::{GraphViewOps, NodeViewOps},
};
use ahash::RandomState;
use indexmap::IndexSet;
use iter_enum::{DoubleEndedIterator, ExactSizeIterator, FusedIterator, Iterator};
use ouroboros::self_referencing;
use raphtory_api::core::storage::{
    segmented_bitset::{self, SegmentedBitset},
    timeindex::EventTime,
};
use raphtory_storage::core_ops::CoreGraphOps;
use rayon::{
    iter::{
        plumbing::{bridge, Consumer, Producer, ProducerCallback, UnindexedConsumer},
        Either,
    },
    prelude::*,
};
use std::{
    collections::HashMap,
    fmt::{Debug, Formatter},
    hash::{BuildHasher, Hash},
    marker::PhantomData,
    ops::Range,
    sync::Arc,
};
use storage::state::{StateIndex, StateIndexIter};

#[derive(Debug)]
pub enum Index<K> {
    Full(Arc<StateIndex<K>>),
    Partial(Arc<IndexSet<K, RandomState>>),
    /// Keys in ascending order, one bitmap per storage segment. `exact`: the producer proved
    /// every key passes the filter it was built for.
    Segmented {
        keys: SegmentedBitset,
        exact: bool,
    },
}

impl<K> From<StateIndex<K>> for Index<K> {
    fn from(index: StateIndex<K>) -> Self {
        Self::Full(Arc::new(index))
    }
}

impl<K> From<IndexSet<K, RandomState>> for Index<K> {
    fn from(index: IndexSet<K, RandomState>) -> Self {
        Self::Partial(Arc::new(index))
    }
}

impl<K> Default for Index<K> {
    fn default() -> Self {
        Self::Partial(Arc::new(IndexSet::default()))
    }
}

impl<K> Clone for Index<K> {
    fn clone(&self) -> Self {
        match self {
            Index::Full(index) => Index::Full(index.clone()),
            Index::Partial(index) => Index::Partial(index.clone()),
            Index::Segmented { keys, exact } => Index::Segmented {
                keys: keys.clone(),
                exact: *exact,
            },
        }
    }
}

impl<K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> FromIterator<K> for Index<K> {
    fn from_iter<T: IntoIterator<Item = K>>(iter: T) -> Self {
        Self::Partial(Arc::new(IndexSet::from_iter(iter)))
    }
}

/// Parallel iterator over the keys of an [`Index`].
///
/// This is a single concrete type for every `Index` variant (the variant is matched per
/// item in [`IndexIter`]) so that each rayon pipeline built on top of it is compiled once,
/// instead of once per variant as with an `Either` of per-variant iterators. It splits
/// evenly by position and never materialises the keys.
pub struct IndexParIter<K> {
    index: Index<K>,
}

impl<K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> ParallelIterator
    for IndexParIter<K>
{
    type Item = K;

    fn drive_unindexed<C: UnindexedConsumer<K>>(self, consumer: C) -> C::Result {
        bridge(self, consumer)
    }

    fn opt_len(&self) -> Option<usize> {
        Some(self.index.len())
    }
}

impl<K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> IndexedParallelIterator
    for IndexParIter<K>
{
    fn len(&self) -> usize {
        self.index.len()
    }

    fn drive<C: Consumer<K>>(self, consumer: C) -> C::Result {
        bridge(self, consumer)
    }

    fn with_producer<CB: ProducerCallback<K>>(self, callback: CB) -> CB::Output {
        let len = self.index.len();
        callback.callback(IndexIter::new(&self.index, 0, len))
    }
}

/// Iterator (and rayon producer) over the positions `start..end` of an [`Index`]
pub struct IndexIter<'a, K> {
    index: &'a Index<K>,
    start: usize,
    end: usize,
    /// For `Index::Full`, the chunks containing `start` and `end - 1`
    front_chunk: usize,
    back_chunk: usize,
    /// For `Index::Segmented`, the keys at `start..end`
    bits: Option<segmented_bitset::Iter<'a>>,
}

/// The chunk containing flat position `pos` (`offsets[0] == 0`, so this never underflows)
#[inline]
fn chunk_of(offsets: &[usize], pos: usize) -> usize {
    offsets.partition_point(|&offset| offset <= pos) - 1
}

impl<'a, K: Copy + Eq + Hash + Into<usize> + From<usize>> IndexIter<'a, K> {
    fn new(index: &'a Index<K>, start: usize, end: usize) -> Self {
        let (front_chunk, back_chunk) = match index {
            Index::Full(state) if start < end => {
                let offsets = state.offsets();
                (chunk_of(offsets, start), chunk_of(offsets, end - 1))
            }
            _ => (0, 0),
        };
        let bits = match index {
            Index::Segmented { keys, .. } => Some(keys.range(start..end)),
            _ => None,
        };
        Self {
            index,
            start,
            end,
            front_chunk,
            back_chunk,
            bits,
        }
    }
}

impl<'a, K: Copy + Eq + Hash + Into<usize> + From<usize>> Iterator for IndexIter<'a, K> {
    type Item = K;

    #[inline]
    fn next(&mut self) -> Option<K> {
        if self.start >= self.end {
            return None;
        }
        let pos = self.start;
        self.start += 1;
        Some(match self.index {
            Index::Full(state) => {
                let offsets = state.offsets();
                // skip past the end of the current chunk (and any empty chunks)
                while offsets[self.front_chunk + 1] <= pos {
                    self.front_chunk += 1;
                }
                K::from(
                    self.front_chunk * state.max_page_len() as usize
                        + (pos - offsets[self.front_chunk]),
                )
            }
            Index::Partial(set) => *set.get_index(pos).unwrap(),
            Index::Segmented { .. } => {
                K::from(self.bits.as_mut().and_then(Iterator::next).unwrap())
            }
        })
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.end.saturating_sub(self.start);
        (len, Some(len))
    }
}

impl<'a, K: Copy + Eq + Hash + Into<usize> + From<usize>> DoubleEndedIterator for IndexIter<'a, K> {
    #[inline]
    fn next_back(&mut self) -> Option<K> {
        if self.start >= self.end {
            return None;
        }
        self.end -= 1;
        let pos = self.end;
        Some(match self.index {
            Index::Full(state) => {
                let offsets = state.offsets();
                // step back before the start of the current chunk (and any empty chunks)
                while offsets[self.back_chunk] > pos {
                    self.back_chunk -= 1;
                }
                K::from(
                    self.back_chunk * state.max_page_len() as usize
                        + (pos - offsets[self.back_chunk]),
                )
            }
            Index::Partial(set) => *set.get_index(pos).unwrap(),
            Index::Segmented { .. } => K::from(
                self.bits
                    .as_mut()
                    .and_then(DoubleEndedIterator::next_back)
                    .unwrap(),
            ),
        })
    }
}

impl<'a, K: Copy + Eq + Hash + Into<usize> + From<usize>> ExactSizeIterator for IndexIter<'a, K> {}

impl<'a, K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> Producer
    for IndexIter<'a, K>
{
    type Item = K;
    type IntoIter = Self;

    fn into_iter(self) -> Self {
        self
    }

    fn split_at(self, index: usize) -> (Self, Self) {
        let mid = self.start + index;
        (
            IndexIter::new(self.index, self.start, mid),
            IndexIter::new(self.index, mid, self.end),
        )
    }
}

impl Index<VID> {
    pub fn for_graph<'graph>(graph: impl GraphViewOps<'graph>) -> Self {
        let (node_list, trusted) = graph.trusted_node_list();
        if trusted {
            match node_list {
                NodeList::All { .. } => Self::Full(graph.core_graph().node_state_index().into()),
                list @ NodeList::NodeTypeIdx { .. } => list.into_index(graph.core_graph()),
                NodeList::List { elems } => elems,
            }
        } else {
            Self::from_iter(graph.nodes().iter().map(|node| node.node))
        }
    }
}

impl<K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> Index<K> {
    pub fn new(keys: impl Into<Arc<IndexSet<K, RandomState>>>) -> Self {
        Self::Partial(keys.into())
    }

    /// Keys from a segmented bitset, in ascending key order.
    pub fn from_segmented(keys: SegmentedBitset, exact: bool) -> Self {
        Self::Segmented { keys, exact }
    }

    /// The keys' bitset, when they are one.
    pub fn segmented(&self) -> Option<&SegmentedBitset> {
        match self {
            Index::Segmented { keys, .. } => Some(keys),
            _ => None,
        }
    }

    /// True when this is a pushdown candidate list whose producer proved
    /// every key matches its filter.
    pub fn dynamically_exact(&self) -> bool {
        matches!(self, Index::Segmented { exact: true, .. })
    }

    /// Drops any exactness claim, for when a filter that is *not* reflected in
    /// the keys is applied on top of this index. `exact` means every key
    /// satisfies the filter that produced the index, so it stops being true
    /// the moment the caller's predicate grows past that filter.
    pub fn into_inexact(self) -> Self {
        match self {
            Index::Segmented { keys, .. } => Index::Segmented { keys, exact: false },
            other => other,
        }
    }

    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = K> + '_ {
        match self {
            Index::Full(index) => Either::Left(Either::Left(index.iter())),
            Index::Partial(index) => Either::Left(Either::Right(index.iter().copied())),
            Index::Segmented { keys, .. } => Either::Right(keys.iter().map(K::from)),
        }
    }

    pub fn into_par_iter(self) -> IndexParIter<K> {
        IndexParIter { index: self }
    }

    #[inline]
    pub fn index(&self, key: &K) -> Option<usize> {
        match self {
            Index::Full(index) => index.resolve(*key),
            Index::Partial(index) => index.get_index_of(key),
            Index::Segmented { keys, .. } => keys.rank((*key).into()),
        }
    }

    #[inline]
    pub fn value(&self, i: usize) -> Option<K> {
        match self {
            Index::Full(index) => index.global_index(i),
            Index::Partial(index) => index.get_index(i).copied(),
            Index::Segmented { keys, .. } => keys.select(i).map(K::from),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Index::Full(index) => index.len(),
            Index::Partial(index) => index.len(),
            Index::Segmented { keys, .. } => keys.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn contains(&self, key: &K) -> bool {
        match self {
            Index::Full(index) => index.resolve(*key).is_some(),
            Index::Partial(index) => index.contains(key),
            Index::Segmented { keys, .. } => keys.contains((*key).into()),
        }
    }

    pub fn par_iter(&self) -> impl IndexedParallelIterator<Item = (usize, K)> + '_ {
        self.clone().into_par_iter().enumerate()
    }

    pub fn intersection(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Full(_), Self::Partial(a)) => Self::Partial(a.clone()),
            (Self::Partial(a), Self::Full(_)) => Self::Partial(a.clone()),
            (Self::Partial(a), Self::Partial(b)) => a.intersection(b).copied().collect(),
            (Self::Segmented { keys: a, exact: ea }, Self::Segmented { keys: b, exact: eb }) => {
                Self::Segmented {
                    keys: a.intersection(b),
                    exact: *ea && *eb,
                }
            }
            (segmented @ Self::Segmented { .. }, Self::Full(_))
            | (Self::Full(_), segmented @ Self::Segmented { .. }) => segmented.clone(),
            // a hash-set side carries no exactness claim
            (Self::Segmented { keys: a, .. }, Self::Partial(b)) => Self::Segmented {
                keys: a.filter(|key| b.contains(&K::from(key))),
                exact: false,
            },
            // keeps the left side's insertion order, so stays Partial
            (Self::Partial(a), Self::Segmented { keys: b, .. }) => a
                .iter()
                .copied()
                .filter(|key| b.contains((*key).into()))
                .collect(),
            (Self::Full(_), Self::Full(_)) => self.clone(),
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Full(index), Self::Partial(_) | Self::Segmented { .. })
            | (Self::Partial(_) | Self::Segmented { .. }, Self::Full(index)) => {
                Self::Full(index.clone())
            }
            (Self::Full(left), Self::Full(right)) => Self::Full(Arc::new(left.union(right))),
            (Self::Partial(left), Self::Partial(right)) => left.union(right).copied().collect(),
            (Self::Segmented { keys: a, exact: ea }, Self::Segmented { keys: b, exact: eb }) => {
                Self::Segmented {
                    keys: a.union(b),
                    exact: *ea && *eb,
                }
            }
            // mixed orders have no common canonical form: collect to Partial
            (Self::Segmented { keys: a, .. }, Self::Partial(b)) => {
                a.iter().map(K::from).chain(b.iter().copied()).collect()
            }
            (Self::Partial(a), Self::Segmented { keys: b, .. }) => {
                a.iter().copied().chain(b.iter().map(K::from)).collect()
            }
        }
    }

    /// Whether every key of `self` is also in `other`.
    ///
    /// A false negative only costs a caller an optimisation, but a false
    /// positive is unsound — `OrOp::const_value_in_domain` answers
    /// `Some(true)` on the strength of this — so the wildcard arms are only
    /// the two directions that are safe for *any* variant, and every other
    /// pairing is spelled out. `exact` plays no part: this is a question about
    /// key sets, not about what the keys satisfy.
    pub fn is_subset(&self, other: &Self) -> bool {
        match (self, other) {
            // `Full` holds every key, so it contains anything
            (_, Index::Full(_)) => true,
            // and nothing else is known to hold every key
            (Index::Full(_), _) => false,
            (Index::Partial(a), Index::Partial(b)) => a.is_subset(b.as_ref()),
            (Index::Segmented { keys: a, .. }, Index::Segmented { keys: b, .. }) => a.is_subset(b),
            (Index::Segmented { keys: a, .. }, Index::Partial(b)) => {
                a.iter().all(|key| b.contains(&K::from(key)))
            }
            (Index::Partial(a), Index::Segmented { keys: b, .. }) => {
                a.iter().all(|key| b.contains((*key).into()))
            }
        }
    }
}

#[derive(Clone)]
pub struct PartialIndexIntoIter<K> {
    range: Range<usize>,
    index: Arc<IndexSet<K, RandomState>>,
}

impl<K: Eq + Hash + Copy> Iterator for PartialIndexIntoIter<K> {
    type Item = K;

    fn next(&mut self) -> Option<Self::Item> {
        let i = self.range.next()?;
        self.index.get_index(i).copied()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.range.size_hint()
    }

    fn count(self) -> usize
    where
        Self: Sized,
    {
        self.range.count()
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        let i = self.range.nth(n)?;
        self.index.get_index(i).copied()
    }
}

impl<K: Eq + Hash + Copy> DoubleEndedIterator for PartialIndexIntoIter<K> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let i = self.range.next_back()?;
        self.index.get_index(i).copied()
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        let i = self.range.nth_back(n)?;
        self.index.get_index(i).copied()
    }
}

impl<K: Eq + Hash + Copy> ExactSizeIterator for PartialIndexIntoIter<K> {}

/// Walks a [`SegmentedBitset`] it owns.
#[self_referencing]
struct SegmentedWalk {
    keys: SegmentedBitset,
    #[borrows(keys)]
    #[covariant]
    iter: segmented_bitset::Iter<'this>,
}

impl SegmentedWalk {
    fn over(keys: SegmentedBitset, positions: Range<usize>) -> Self {
        SegmentedWalkBuilder {
            keys,
            iter_builder: |keys| keys.range(positions),
        }
        .build()
    }
}

/// The keys of a [`Index::Segmented`].
pub struct SegmentedIndexIntoIter<K> {
    /// Boxed: it walks from both ends, which would make every [`IndexIntoIter`] large.
    walk: Box<SegmentedWalk>,
    _key: PhantomData<K>,
}

impl<K> SegmentedIndexIntoIter<K> {
    fn new(keys: SegmentedBitset) -> Self {
        let len = keys.len();
        Self {
            walk: Box::new(SegmentedWalk::over(keys, 0..len)),
            _key: PhantomData,
        }
    }
}

impl<K> Clone for SegmentedIndexIntoIter<K> {
    fn clone(&self) -> Self {
        Self {
            walk: Box::new(SegmentedWalk::over(
                self.walk.borrow_keys().clone(),
                self.walk.borrow_iter().positions(),
            )),
            _key: PhantomData,
        }
    }
}

impl<K: From<usize>> Iterator for SegmentedIndexIntoIter<K> {
    type Item = K;

    fn next(&mut self) -> Option<Self::Item> {
        self.walk.with_iter_mut(|iter| iter.next()).map(K::from)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.walk.borrow_iter().size_hint()
    }

    fn count(self) -> usize {
        self.walk.borrow_iter().len()
    }

    fn last(mut self) -> Option<Self::Item> {
        self.next_back()
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        self.walk.with_iter_mut(|iter| iter.nth(n)).map(K::from)
    }
}

impl<K: From<usize>> DoubleEndedIterator for SegmentedIndexIntoIter<K> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.walk
            .with_iter_mut(|iter| iter.next_back())
            .map(K::from)
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        self.walk
            .with_iter_mut(|iter| iter.nth_back(n))
            .map(K::from)
    }
}

impl<K: From<usize>> ExactSizeIterator for SegmentedIndexIntoIter<K> {}

impl<K: From<usize>> std::iter::FusedIterator for SegmentedIndexIntoIter<K> {}

#[derive(Clone, Iterator, DoubleEndedIterator, ExactSizeIterator, FusedIterator)]
pub enum IndexIntoIter<K> {
    Full(StateIndexIter<Arc<StateIndex<K>>, K>),
    Partial(PartialIndexIntoIter<K>),
    Segmented(SegmentedIndexIntoIter<K>),
}

impl<K: Copy + Eq + Hash + Into<usize> + From<usize> + Send + Sync> IntoIterator for Index<K> {
    type Item = K;
    type IntoIter = IndexIntoIter<K>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Index::Full(index) => IndexIntoIter::Full(index.arc_into_iter()),
            Index::Partial(index) => IndexIntoIter::Partial(PartialIndexIntoIter {
                range: 0..index.len(),
                index,
            }),
            Index::Segmented { keys, .. } => {
                IndexIntoIter::Segmented(SegmentedIndexIntoIter::new(keys))
            }
        }
    }
}

#[derive(Clone)]
pub struct NodeState<'graph, V, G> {
    base_graph: G,
    values: Arc<[V]>,
    keys: Index<VID>,
    _marker: PhantomData<&'graph ()>,
}

impl<'graph, V: Debug + Clone + Send + Sync + 'graph, G: GraphViewOps<'graph>> Debug
    for NodeState<'graph, V, G>
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.iter().map(|(node, value)| (node.id(), value)))
            .finish()
    }
}

impl<'graph, RHS: Send + Sync, V: PartialEq<RHS> + Send + Sync + Clone + 'graph, G>
    PartialEq<Vec<RHS>> for NodeState<'graph, V, G>
{
    fn eq(&self, other: &Vec<RHS>) -> bool {
        self.values.par_iter().eq(other)
    }
}

impl<'graph, RHS: Send + Sync, V: PartialEq<RHS> + Send + Sync + Clone + 'graph, G>
    PartialEq<&[RHS]> for NodeState<'graph, V, G>
{
    fn eq(&self, other: &&[RHS]) -> bool {
        self.values.par_iter().eq(*other)
    }
}

impl<'graph, V: Clone + Send + Sync + PartialEq + 'graph, G: GraphViewOps<'graph>>
    PartialEq<NodeState<'graph, V, G>> for NodeState<'graph, V, G>
{
    fn eq(&self, other: &NodeState<'graph, V, G>) -> bool {
        self.len() == other.len()
            && self.par_iter().all(|(node, value)| {
                other
                    .get_by_node(node.id())
                    .map(|v| <&V as ToOwnedValue<V>>::to_owned_value(v) == value.clone())
                    .unwrap_or(false)
            })
    }
}

impl<
        'graph,
        K: AsNodeRef,
        RHS: Send + Sync,
        V: PartialEq<RHS> + Send + Sync + Clone + 'graph,
        G: GraphViewOps<'graph>,
        S,
    > PartialEq<HashMap<K, RHS, S>> for NodeState<'graph, V, G>
{
    fn eq(&self, other: &HashMap<K, RHS, S>) -> bool {
        other.len() == self.len()
            && other
                .iter()
                .all(|(k, rhs)| self.get_by_node(k).filter(|&lhs| lhs == rhs).is_some())
    }
}

impl<'graph, V, G: IntoDynamic> NodeState<'graph, V, G> {
    pub fn into_dyn(self) -> NodeState<'graph, V, DynamicGraph> {
        NodeState::new(self.base_graph.into_dynamic(), self.values, self.keys)
    }
}

impl<'graph, V, G: GraphViewOps<'graph>> NodeState<'graph, V, G> {
    /// Construct a node state from an eval result
    ///
    /// # Arguments
    /// - `graph`: the graph view
    /// - `values`: the values indexed by flat position (i.e., `values.len() == index.len()`).
    pub fn new_from_eval(graph: G, values: Vec<V>) -> Self {
        let index = Index::for_graph(graph.clone());
        // Values are already in flat index order from TaskRunner
        Self::new(graph, values.into(), index)
    }

    /// Construct a node state from an eval result
    ///
    /// # Arguments
    /// - `graph`: the graph view
    /// - `values`: the values indexed by flat position (i.e., `values.len() == index.len()`).
    /// - `index`: the index mapping VID to flat position in values
    pub fn new_from_eval_with_index(graph: G, values: Vec<V>, index: Index<VID>) -> Self {
        // Values are already in flat index order from TaskRunner
        Self::new(graph, values.into(), index)
    }

    /// Construct a node state from an eval result, mapping values
    ///
    /// # Arguments
    /// - `graph`: the graph view
    /// - `values`: the values indexed by flat position (i.e., `values.len() == index.len()`).
    /// - `map`: Closure mapping input to output values
    pub fn new_from_eval_mapped_with_index<R: Clone>(
        graph: G,
        values: Vec<R>,
        index: Index<VID>,
        map: impl Fn(R) -> V,
    ) -> Self
    where
        V: std::fmt::Debug,
    {
        // Values are already in flat index order from TaskRunner, just map them
        let values = values.into_iter().map(map).collect();
        Self::new(graph, values, index)
    }

    /// Construct a node state from an eval result, mapping values
    ///
    /// # Arguments
    /// - `graph`: the graph view
    /// - `values`: the values indexed by flat position (i.e., `values.len() == index.len()`).
    /// - `map`: Closure mapping input to output values
    pub fn new_from_eval_mapped<R: Clone>(graph: G, values: Vec<R>, map: impl Fn(R) -> V) -> Self
    where
        V: std::fmt::Debug,
    {
        let index = Index::for_graph(graph.clone());
        // Values are already in flat index order from TaskRunner, just map them
        let values = values.into_iter().map(map).collect();
        Self::new(graph, values, index)
    }

    /// create a new empty NodeState
    pub fn new_empty(graph: G) -> Self {
        Self::new(graph, [].into(), Index::default())
    }

    /// create a new NodeState from a list of values for the node (takes care of creating an index for
    /// node filtering when needed)
    pub fn new_from_values(graph: G, values: impl Into<Arc<[V]>>) -> Self {
        let index = Index::for_graph(&graph);
        Self::new(graph, values.into(), index)
    }

    /// create a new NodeState from a HashMap of values
    ///
    /// Errors with `NodeMissingError` if a key is not a node of `graph`.
    pub fn new_from_map<R, S: BuildHasher>(
        graph: G,
        mut values: HashMap<VID, R, S>,
        map: impl Fn(R) -> V,
    ) -> Result<Self, GraphError> {
        if let Some(&missing) = values.keys().find(|&&node| !graph.has_node(node)) {
            return Err(GraphError::NodeMissingError(
                graph.core_graph().node_id(missing),
            ));
        }
        if values.len() == graph.count_nodes() {
            let values: Vec<_> = graph
                .nodes()
                .iter()
                .map(|node| map(values.remove(&node.node).unwrap()))
                .collect();
            Ok(Self::new_from_values(graph, values))
        } else {
            let (index, values): (IndexSet<VID, RandomState>, Vec<_>) = graph
                .nodes()
                .iter()
                .flat_map(|node| Some((node.node, map(values.remove(&node.node)?))))
                .unzip();
            Ok(Self::new(
                graph,
                values.into(),
                Index::Partial(index.into()),
            ))
        }
    }

    pub fn keys(&self) -> &Index<VID> {
        &self.keys
    }
}

impl<'graph, V, G: GraphViewOps<'graph>> NodeState<'graph, V, G> {
    pub fn new(base_graph: G, values: Arc<[V]>, keys: Index<VID>) -> Self {
        Self {
            base_graph,
            values,
            keys,
            _marker: PhantomData,
        }
    }

    pub fn values(&self) -> &Arc<[V]> {
        &self.values
    }

    pub fn ids(&self) -> &Index<VID> {
        &self.keys
    }
}

impl<'graph, V: Send + Sync + Clone + 'graph, G: GraphViewOps<'graph>> IntoIterator
    for NodeState<'graph, V, G>
{
    type Item = (NodeView<'graph, G>, V);
    type IntoIter = Box<dyn Iterator<Item = Self::Item> + 'graph>;

    fn into_iter(self) -> Self::IntoIter {
        self.nodes()
            .clone()
            .into_iter()
            .zip(self.into_iter_values())
            .into_dyn_boxed()
    }
}

impl<'a, 'graph: 'a, V: Clone + Send + Sync + 'graph, G: GraphViewOps<'graph>>
    NodeStateOps<'a, 'graph> for NodeState<'graph, V, G>
{
    type Graph = G;
    type BaseGraph = G;
    type Select = Const<bool>;
    type Value = &'a V;
    type OwnedValue = V;
    type OutputType = Self;

    fn graph(&self) -> &Self::Graph {
        &self.base_graph
    }

    fn base_graph(&self) -> &Self::BaseGraph {
        &self.base_graph
    }

    fn iter_values(&'a self) -> impl Iterator<Item = Self::Value> + 'a
    where
        'graph: 'a,
    {
        self.values.iter()
    }

    fn par_iter_values(&'a self) -> impl ParallelIterator<Item = Self::Value> + 'a
    where
        'graph: 'a,
    {
        self.values.par_iter()
    }

    #[allow(refining_impl_trait)]
    fn into_iter_values(self) -> impl Iterator<Item = Self::OwnedValue> + 'graph {
        (0..self.values.len()).map(move |i| self.values[i].clone())
    }

    #[allow(refining_impl_trait)]
    fn into_par_iter_values(self) -> impl ParallelIterator<Item = Self::OwnedValue> + 'graph {
        (0..self.values.len())
            .into_par_iter()
            .map(move |i| self.values[i].clone())
    }

    fn iter(&'a self) -> impl Iterator<Item = (NodeView<'a, &'a Self::Graph>, Self::Value)> + 'a
    where
        'graph: 'a,
    {
        self.keys
            .iter()
            .zip(self.values.iter())
            .map(move |(n, v)| (NodeView::new_internal(&self.base_graph, n), v))
    }

    fn nodes<'g>(&self) -> Nodes<'graph, Self::BaseGraph, Self::Graph, Self::Select> {
        Nodes::new_filtered(
            self.base_graph.clone(),
            self.base_graph.clone(),
            Const(true),
            NodeList::from(self.keys.clone()),
        )
    }

    fn par_iter(
        &'a self,
    ) -> impl ParallelIterator<
        Item = (
            NodeView<'a, &'a <Self as NodeStateOps<'a, 'graph>>::Graph>,
            <Self as NodeStateOps<'a, 'graph>>::Value,
        ),
    >
    where
        'graph: 'a,
    {
        self.keys.par_iter().map(move |(val_id, n)| {
            (
                NodeView::new_internal(&self.base_graph, n),
                &self.values[val_id],
            )
        })
    }

    fn get_by_node<N: AsNodeRef>(&'a self, node: N) -> Option<Self::Value> {
        let id = self.base_graph.internalise_node(node.as_node_ref())?;
        self.keys.index(&id).map(|i| &self.values[i])
    }

    fn len(&self) -> usize {
        self.values.len()
    }

    fn construct(
        &self,
        base_graph: Self::BaseGraph,
        _graph: Self::Graph,
        keys: IndexSet<VID, RandomState>,
        values: Vec<Self::OwnedValue>,
    ) -> Self
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        NodeState::new(base_graph, values.into(), Index::new(keys))
    }
}

impl<'graph, G: GraphViewOps<'graph>>
    NodeState<'graph, History<'graph, NodeView<'graph, DynamicGraph>>, G>
{
    pub fn t(&self) -> NodeState<'graph, HistoryTimestamp<NodeView<'graph, DynamicGraph>>, G> {
        let values = self
            .values
            .iter()
            .map(|h| h.clone().t())
            .collect::<Vec<HistoryTimestamp<NodeView<DynamicGraph>>>>()
            .into();
        NodeState::new(self.base_graph.clone(), values, self.keys.clone())
    }

    pub fn dt(&self) -> NodeState<'graph, HistoryDateTime<NodeView<'graph, DynamicGraph>>, G> {
        let values = self
            .values
            .iter()
            .map(|h| h.clone().dt())
            .collect::<Vec<HistoryDateTime<NodeView<DynamicGraph>>>>()
            .into();
        NodeState::new(self.base_graph.clone(), values, self.keys.clone())
    }

    pub fn event_id(&self) -> NodeState<'graph, HistoryEventId<NodeView<'graph, DynamicGraph>>, G> {
        let values = self
            .values
            .iter()
            .map(|h| h.clone().event_id())
            .collect::<Vec<HistoryEventId<NodeView<DynamicGraph>>>>()
            .into();
        NodeState::new(self.base_graph.clone(), values, self.keys.clone())
    }

    pub fn earliest_time(&self) -> Option<EventTime> {
        self.values.iter().filter_map(|h| h.earliest_time()).min()
    }

    pub fn latest_time(&self) -> Option<EventTime> {
        self.values.iter().filter_map(|h| h.latest_time()).max()
    }

    /// Collect and return all the contained time entries as a sorted list
    pub fn collect_time_entries(&self) -> Vec<EventTime> {
        let mut entries: Vec<EventTime> = self
            .par_iter_values()
            .flat_map_iter(|hist| hist.iter())
            .collect();
        entries.par_sort_unstable();
        entries
    }

    /// Flattens all history objects into a single history object with all time entries ordered.
    pub fn flatten(
        &self,
    ) -> History<'graph, CompositeHistory<'graph, NodeView<'graph, DynamicGraph>>> {
        let histories: Vec<_> = self.par_iter_values().map(|hist| hist.0.clone()).collect();
        compose_history_from_items(histories)
    }
}
