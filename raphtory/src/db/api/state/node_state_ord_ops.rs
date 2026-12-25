use crate::db::{api::state::node_state_ops::NodeStateOps, graph::node::NodeView};
use chrono::{DateTime, Utc};
use num_traits::float::FloatCore;
use ordered_float::OrderedFloat;
use parking_lot::RwLock;
use raphtory_api::core::storage::{arc_str::ArcStr, timeindex::EventTime};
use rayon::{
    iter::{IntoParallelIterator, ParallelIterator},
    slice::ParallelSliceMut,
};
use std::{
    cmp::{Ordering, Reverse},
    collections::BinaryHeap,
    fmt::{Debug, Formatter},
    ops::Deref,
};

trait AsOrd {
    type Ordered: ?Sized + Ord;
    /// Converts reference of this type into reference of an ordered Type.
    ///
    /// This is the same as AsRef (with the additional constraint that the target type needs to be ordered).
    ///
    /// Importantly, unlike AsRef, this blanket-implements the trivial conversion from a type to itself!
    fn as_ord(&self) -> &Self::Ordered;
}

trait IsFloat: FloatCore {}

impl IsFloat for f32 {}

impl IsFloat for f64 {}

// implement on references to avoid conflicts with Ord
impl<T: IsFloat> AsOrd for &T {
    type Ordered = OrderedFloat<T>;
    fn as_ord(&self) -> &OrderedFloat<T> {
        (*self).into()
    }
}

impl<T: IsFloat> AsOrd for &(T, T) {
    type Ordered = (OrderedFloat<T>, OrderedFloat<T>);
    fn as_ord(&self) -> &(OrderedFloat<T>, OrderedFloat<T>) {
        // Safety: OrderedFloat is #[repr(transparent)] and has no invalid values, i.e. there is no physical difference between OrderedFloat and Float.
        unsafe { &*(*self as *const (T, T) as *const (OrderedFloat<T>, OrderedFloat<T>)) }
    }
}

impl<T: IsFloat> AsOrd for &Option<T> {
    type Ordered = Option<OrderedFloat<T>>;
    fn as_ord(&self) -> &Option<OrderedFloat<T>> {
        // Safety: OrderedFloat is #[repr(transparent)] over T; Option<OrderedFloat<T>> has the same layout as Option<T> for the same T.
        unsafe { &*(*self as *const Option<T> as *const Option<OrderedFloat<T>>) }
    }
}

impl<T: IsFloat> AsOrd for Option<T> {
    type Ordered = Option<OrderedFloat<T>>;
    fn as_ord(&self) -> &Option<OrderedFloat<T>> {
        // Safety: OrderedFloat is #[repr(transparent)] over T; Option<OrderedFloat<T>> has the same layout as Option<T> for the same T.
        unsafe { &*(self as *const Option<T> as *const Option<OrderedFloat<T>>) }
    }
}

pub trait OrderedNodeStateOps<'a, 'graph: 'a>: NodeStateOps<'a, 'graph>
where
    Self::Value: Ord,
{
    /// Sorts the `AlgorithmResult` by its values in ascending or descending order.
    ///
    /// Arguments:
    ///
    /// * `reverse`: If `true`, sorts the result in descending order; otherwise, sorts in ascending order.
    ///
    /// Returns:
    ///
    /// A sorted vector of tuples containing keys of type `H` and values of type `Y`.
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// Retrieves the top-k elements from the `AlgorithmResult` based on its values.
    ///
    /// Arguments:
    ///
    /// * `k`: The number of elements to retrieve.
    /// * `percentage`: If `true`, the `k` parameter is treated as a percentage of total elements.
    /// * `reverse`: If `true`, retrieves the elements in descending order; otherwise, in ascending order.
    ///
    /// Returns:
    ///
    /// A vector of tuples with keys of type `H` and values of type `Y`.
    /// If `percentage` is `true`, the returned vector contains the top `k` percentage of elements.
    /// If `percentage` is `false`, the returned vector contains the top `k` elements.
    /// Returns empty vec if the result is empty or if `k` is 0.
    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// Returns a tuple of the min result with its key
    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    /// The minimum value, or `None` if empty.
    fn min(&'a self) -> Option<Self::Value> {
        self.min_item().map(|(_, v)| v)
    }

    /// Returns a tuple of the max result with its key
    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    fn max(&'a self) -> Option<Self::Value> {
        self.max_item().map(|(_, v)| v)
    }

    /// Returns a tuple of the median result with its key
    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    /// The median value, or `None` if empty.
    fn median(&'a self) -> Option<Self::Value> {
        self.median_item().map(|(_, v)| v)
    }
}

pub trait AsOrderedNodeStateOps<'a, 'graph: 'a>: NodeStateOps<'a, 'graph> {
    /// Sorts the `AlgorithmResult` by its values in ascending or descending order.
    ///
    /// Arguments:
    ///
    /// * `reverse`: If `true`, sorts the result in descending order; otherwise, sorts in ascending order.
    ///
    /// Returns:
    ///
    /// A sorted vector of tuples containing keys of type `H` and values of type `Y`.
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// Retrieves the top-k elements from the `AlgorithmResult` based on its values.
    ///
    /// Arguments:
    ///
    /// * `k`: The number of elements to retrieve.
    /// * `percentage`: If `true`, the `k` parameter is treated as a percentage of total elements.
    /// * `reverse`: If `true`, retrieves the elements in descending order; otherwise, in ascending order.
    ///
    /// Returns:
    ///
    /// An `a vector of tuples with keys of type `H` and values of type `Y`.
    /// If `percentage` is `true`, the returned vector contains the top `k` percentage of elements.
    /// If `percentage` is `false`, the returned vector contains the top `k` elements.
    /// Returns empty vec if the result is empty or if `k` is 0.
    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// Returns a tuple of the min result with its key
    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    /// The minimum value, or `None` if empty.
    fn min(&'a self) -> Option<Self::Value> {
        self.min_item().map(|(_, v)| v)
    }

    /// Returns a tuple of the max result with its key
    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    fn max(&'a self) -> Option<Self::Value> {
        self.max_item().map(|(_, v)| v)
    }

    /// Returns a tuple of the median result with its key
    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    /// The median value, or `None` if empty.
    fn median(&'a self) -> Option<Self::Value> {
        self.median_item().map(|(_, v)| v)
    }
}

impl<'a, 'graph: 'a, V: NodeStateOps<'a, 'graph>> OrderedNodeStateOps<'a, 'graph> for V
where
    V::Value: Ord,
{
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        if reverse {
            self.sort_by_values_by(|a, b| a.cmp(b).reverse())
        } else {
            self.sort_by_values_by(Ord::cmp)
        }
    }

    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        self.top_k_by(Ord::cmp, k)
    }

    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        self.bottom_k_by(Ord::cmp, k)
    }

    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.min_item_by(Ord::cmp)
    }

    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.max_item_by(Ord::cmp)
    }

    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.median_item_by(Ord::cmp)
    }
}

impl<'a, 'graph: 'a, V: NodeStateOps<'a, 'graph>> AsOrderedNodeStateOps<'a, 'graph> for V
where
    V::Value: AsOrd,
{
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        if reverse {
            self.sort_by_values_by(|a, b| a.as_ord().cmp(b.as_ord()).reverse())
        } else {
            self.sort_by_values_by(|a, b| a.as_ord().cmp(b.as_ord()))
        }
    }

    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        self.top_k_by(|a, b| a.as_ord().cmp(b.as_ord()), k)
    }

    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    //NodeState<'graph, Self::OwnedValue, Self::BaseGraph, Self::Graph>
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        self.bottom_k_by(|a, b| a.as_ord().cmp(b.as_ord()), k)
    }

    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.min_item_by(|a, b| a.as_ord().cmp(b.as_ord()))
    }

    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.max_item_by(|a, b| a.as_ord().cmp(b.as_ord()))
    }

    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.median_item_by(|a, b| a.as_ord().cmp(b.as_ord()))
    }
}

/// A value found inside an optional node state, and the order it is ranked by.
trait OrdKey {
    type Ordered: ?Sized + Ord;
    fn ord_key(&self) -> &Self::Ordered;
}

impl OrdKey for f64 {
    type Ordered = OrderedFloat<f64>;
    fn ord_key(&self) -> &OrderedFloat<f64> {
        self.into()
    }
}

impl OrdKey for i64 {
    type Ordered = i64;
    fn ord_key(&self) -> &i64 {
        self
    }
}

impl OrdKey for usize {
    type Ordered = usize;
    fn ord_key(&self) -> &usize {
        self
    }
}

impl OrdKey for EventTime {
    type Ordered = EventTime;
    fn ord_key(&self) -> &EventTime {
        self
    }
}

impl OrdKey for DateTime<Utc> {
    type Ordered = DateTime<Utc>;
    fn ord_key(&self) -> &DateTime<Utc> {
        self
    }
}

impl OrdKey for ArcStr {
    type Ordered = ArcStr;
    fn ord_key(&self) -> &ArcStr {
        self
    }
}

/// A value that may be missing: `Some` holds a value to order by, `None` is missing.
trait AsOptionalOrd {
    type Ordered: ?Sized + Ord;
    fn as_optional_ord(&self) -> Option<&Self::Ordered>;
}

impl<T: OrdKey> AsOptionalOrd for Option<T> {
    type Ordered = T::Ordered;
    fn as_optional_ord(&self) -> Option<&T::Ordered> {
        self.as_ref().map(OrdKey::ord_key)
    }
}

impl<T: OrdKey> AsOptionalOrd for &Option<T> {
    type Ordered = T::Ordered;
    fn as_optional_ord(&self) -> Option<&T::Ordered> {
        (*self).as_ref().map(OrdKey::ord_key)
    }
}

/// Orders two values that may be missing; `missing` is how a missing value
/// compares to one that is present.
fn cmp_missing<V: AsOptionalOrd>(a: &V, b: &V, missing: Ordering) -> Ordering {
    match (a.as_optional_ord(), b.as_optional_ord()) {
        (Some(a), Some(b)) => a.cmp(b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => missing,
        (Some(_), None) => missing.reverse(),
    }
}

/// The ordering operations on a node state whose values may be missing.
///
/// `min`, `max`, `median`, `top_k`, `bottom_k` and the `_item` forms leave the
/// missing values out, so they give `None` (or an empty state) only when no
/// value is present. `sort_by_values` keeps every node, with the missing
/// values last in either direction.
pub trait OptionalOrderedNodeStateOps<'a, 'graph: 'a>: NodeStateOps<'a, 'graph> {
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// The `k` largest present values.
    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    /// The `k` smallest present values.
    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph;

    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    fn min(&'a self) -> Option<Self::Value> {
        self.min_item().map(|(_, v)| v)
    }

    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    fn max(&'a self) -> Option<Self::Value> {
        self.max_item().map(|(_, v)| v)
    }

    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)>;

    fn median(&'a self) -> Option<Self::Value> {
        self.median_item().map(|(_, v)| v)
    }
}

impl<'a, 'graph: 'a, V: NodeStateOps<'a, 'graph>> OptionalOrderedNodeStateOps<'a, 'graph> for V
where
    V::Value: AsOptionalOrd,
{
    fn sort_by_values(&'a self, reverse: bool) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        if reverse {
            self.sort_by_values_by(|a, b| cmp_missing(b, a, Ordering::Less))
        } else {
            self.sort_by_values_by(|a, b| cmp_missing(a, b, Ordering::Greater))
        }
    }

    fn top_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        let k = k.min(present_count(self));
        self.top_k_by(|a, b| cmp_missing(a, b, Ordering::Less), k)
    }

    fn bottom_k(&'a self, k: usize) -> Self::OutputType
    where
        Self::BaseGraph: 'graph,
        Self::Graph: 'graph,
    {
        let k = k.min(present_count(self));
        self.bottom_k_by(|a, b| cmp_missing(a, b, Ordering::Greater), k)
    }

    fn min_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.min_item_by(|a, b| cmp_missing(a, b, Ordering::Greater))
            .filter(|(_, v)| v.as_optional_ord().is_some())
    }

    fn max_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        self.max_item_by(|a, b| cmp_missing(a, b, Ordering::Less))
            .filter(|(_, v)| v.as_optional_ord().is_some())
    }

    fn median_item(&'a self) -> Option<(NodeView<'a, &'a Self::Graph>, Self::Value)> {
        median(
            self.par_iter()
                .filter(|(_, v)| v.as_optional_ord().is_some())
                .collect(),
            |(_, a), (_, b)| cmp_missing(a, b, Ordering::Greater),
        )
    }
}

fn present_count<'a, 'graph: 'a, V: NodeStateOps<'a, 'graph>>(state: &'a V) -> usize
where
    V::Value: AsOptionalOrd,
{
    state
        .par_iter_values()
        .filter(|v| v.as_optional_ord().is_some())
        .count()
}

/// The middle item by `cmp` (the upper of the two middle items for an even
/// count), or `None` if there are none.
pub(crate) fn median<V: Send, F: Fn(&V, &V) -> Ordering + Sync>(
    mut values: Vec<V>,
    cmp: F,
) -> Option<V> {
    if values.is_empty() {
        return None;
    }
    values.par_sort_by(cmp);
    let median_index = values.len() / 2;
    values.into_iter().nth(median_index)
}

struct Ordered<V, F> {
    value: V,
    cmp_fn: F,
}

impl<V: Debug, F> Debug for Ordered<V, F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.value.fmt(f)
    }
}

impl<V, F> PartialEq for Ordered<V, F>
where
    F: Fn(&V, &V) -> Ordering,
{
    fn eq(&self, other: &Self) -> bool {
        matches!(self.cmp(other), Ordering::Equal)
    }
}

impl<V, F> Eq for Ordered<V, F> where F: Fn(&V, &V) -> Ordering {}

impl<V, F> PartialOrd for Ordered<V, F>
where
    F: Fn(&V, &V) -> Ordering,
{
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<V, F> Ord for Ordered<V, F>
where
    F: Fn(&V, &V) -> Ordering,
{
    fn cmp(&self, other: &Self) -> Ordering {
        let cmp = &self.cmp_fn;
        cmp(&self.value, &other.value)
    }
}

pub fn top_k<V: Send + Sync, F>(iter: impl IntoIterator<Item = V>, cmp: F, k: usize) -> Vec<V>
where
    F: Fn(&V, &V) -> Ordering + Send + Sync,
{
    let mut heap: BinaryHeap<Reverse<Ordered<V, &F>>> = BinaryHeap::with_capacity(k);

    for v in iter {
        let elem = Reverse(Ordered {
            value: v,
            cmp_fn: &cmp,
        });
        if heap.len() < k {
            // heap is still not full, push the element and return
            heap.push(elem);
        } else if heap.peek() > Some(&elem) {
            // May need to push this element, drop the read guard and wait for write access
            if let Some(mut first_mut) = heap.peek_mut() {
                *first_mut = elem;
            };
        }
    }

    let values: Vec<V> = heap
        .into_sorted_vec()
        .into_iter()
        .map(|Reverse(Ordered { value, .. })| value)
        .collect();

    values
}

#[allow(dead_code)]
pub fn par_top_k<V: Send + Sync, F>(
    iter: impl IntoParallelIterator<Item = V>,
    cmp: F,
    k: usize,
) -> Vec<V>
where
    F: Fn(&V, &V) -> Ordering + Send + Sync,
{
    let heap: RwLock<BinaryHeap<Reverse<Ordered<V, &F>>>> =
        RwLock::new(BinaryHeap::with_capacity(k));

    iter.into_par_iter().for_each(|v| {
        let elem = Reverse(Ordered {
            value: v,
            cmp_fn: &cmp,
        });
        if heap.read_recursive().len() < k {
            let mut write_guard = heap.write();
            if write_guard.len() < k {
                // heap is still not full, push the element and return
                return write_guard.push(elem);
            }
        }
        if heap.read_recursive().peek() >= Some(&elem) {
            // May need to push this element, drop the read guard and wait for write access
            let mut write_guard = heap.write();
            if let Some(mut first_mut) = write_guard.peek_mut() {
                if first_mut.deref() > &elem {
                    *first_mut = elem;
                }
            };
        }
    });

    let values: Vec<V> = heap
        .into_inner()
        .into_sorted_vec()
        .into_iter()
        .map(|Reverse(Ordered { value, .. })| value)
        .collect();

    values
}
