pub(crate) use crate::{
    api::core::storage::timeindex::EventTime,
    core::entities::nodes::node_ref::{AsNodeRef, NodeRef},
    db::{
        api::{
            state::{
                ops, ops::IntoDynNodeOp, LazyNodeState, NodeGroups, NodeOp, NodeState,
                NodeStateGroupBy, NodeStateOps, OptionalOrderedNodeStateOps, OrderedNodeStateOps,
            },
            view::{DynamicGraph, GraphViewOps},
        },
        graph::{node::NodeView, nodes::Nodes},
    },
    errors::GraphError,
    prelude::*,
    python::{
        graph::node_state::node_state::ops::NodeFilterOp,
        types::{repr::Repr, wrappers::iterators::PyBorrowingIterator},
        utils::PyNodeRef,
    },
};
use chrono::{DateTime, Utc};
use pyo3::{
    exceptions::{PyKeyError, PyTypeError},
    prelude::*,
    types::{PyDict, PyNotImplemented},
    IntoPyObjectExt,
};
use raphtory_api::core::{entities::GID, storage::arc_str::ArcStr};
use std::collections::HashMap;

use crate::db::{
    api::state::{ops::DynNodeFilter, OutputTypedNodeState},
    graph::nodes::IntoDynNodes,
};

#[macro_export]
macro_rules! impl_node_state_ops {
    ($name:ident, $value:ty, $inner_t:ty, $to_owned:expr, $computed:literal, $py_value:literal) => {
        impl $name {
            pub fn iter(&self) -> impl Iterator<Item = $value> + '_ {
                self.inner.iter_values().map($to_owned)
            }
        }

        #[pymethods]
        impl $name {
            fn __len__(&self) -> usize {
                self.inner.len()
            }

            /// Iterate over nodes
            ///
            /// Returns:
            ///     Nodes: The nodes
            fn nodes(&self) -> Nodes<'static, DynamicGraph, DynamicGraph, DynNodeFilter<'static>> {
                self.inner.nodes().into_dyn()
            }

            fn __eq__<'py>(
                &self,
                other: &Bound<'py, PyAny>,
                py: Python<'py>,
            ) -> Result<Bound<'py, PyAny>, std::convert::Infallible> {
                let res = if let Ok(other) = other.cast::<Self>() {
                    let other = Bound::get(other);
                    self.inner == other.inner
                } else if let Ok(other) = other.extract::<Vec<$value>>() {
                    self.inner.iter_values().map($to_owned).eq(other.into_iter())
                } else if let Ok(other) = other.extract::<HashMap<PyNodeRef, $value>>() {
                    (self.inner.len() == other.len()
                        && other.into_iter().all(|(node, value)| {
                            self.inner.get_by_node(node).map($to_owned) == Some(value)
                        }))
                } else if let Ok(other) = other.cast::<PyDict>() {
                    self.inner.len() == other.len()
                        && other.items().iter().all(|item| {
                            if let Ok((node_ref, value)) = item.extract::<(PyNodeRef, Bound<'py, PyAny>)>()
                            {
                                self.inner
                                    .get_by_node(node_ref).map($to_owned)
                                    .map(|l_value| {
                                        if let Ok(l_value_py) = l_value.into_bound_py_any(py) {
                                            l_value_py.eq(value).unwrap_or(false)
                                        } else {
                                            false
                                        }
                                    })
                                    .unwrap_or(false)
                            } else {
                                false
                            }
                        })
                } else {
                    return Ok(PyNotImplemented::get(py).to_owned().into_any());
                };
                Ok(res.into_pyobject(py)?.to_owned().into_any())
            }

            fn __iter__(&self) -> PyBorrowingIterator {
                py_borrowing_iter!(self.inner.clone(), $inner_t, |inner| inner
                    .iter_values()
                    .map($to_owned))
            }

            /// Get value for node
            ///
            /// Arguments:
            ///     node (NodeInput): the node
            #[doc = concat!("    default (Optional[", $py_value, "]): the default value. Defaults to None.")]
            ///
            /// Returns:
            #[doc = concat!("    Optional[", $py_value, "]: the value for the node or the default value")]
            #[pyo3(signature = (node, default=None::<$value>))]
            fn get(&self, node: PyNodeRef, default: Option<$value>) -> Option<$value> {
                self.inner.get_by_node(node).map($to_owned).or(default)
            }

            fn __getitem__(&self, node: PyNodeRef) -> PyResult<$value> {
                let node = node.as_node_ref();
                self.inner
                    .get_by_node(node)
                    .map($to_owned)
                    .ok_or_else(|| match node {
                        NodeRef::External(id) => {
                            PyKeyError::new_err(format!("Missing value for node with id {id}"))
                        }
                        NodeRef::Internal(vid) => {
                            let node = self.inner.graph().node(vid);
                            match node {
                                Some(node) => {
                                    PyKeyError::new_err(format!("Missing value {}", node.repr()))
                                }
                                None => PyTypeError::new_err("Invalid node reference"),
                            }
                        }
                    })
            }

            /// Iterate over items
            ///
            /// Returns:
            #[doc = concat!("     Iterator[Tuple[Node, ", $py_value, "]]: Iterator over items")]
            fn items(&self) -> PyBorrowingIterator {
                py_borrowing_iter!(self.inner.clone(), $inner_t, |inner| inner
                    .iter()
                    .map(|(n, v)| (n.cloned(), ($to_owned)(v))))
            }

            /// Iterate over values
            ///
            /// Returns:
            #[doc = concat!("     Iterator[",$py_value, "]: Iterator over values")]
            fn values(&self) -> PyBorrowingIterator {
                self.__iter__()
            }

            /// Sort results by node id
            ///
            /// Returns:
            #[doc = concat!("     ", $computed, ": The sorted node state")]
            fn sorted_by_id(&self) -> NodeState<'static, $value, DynamicGraph> {
                self.inner.sort_by_id()
            }

            fn __repr__(&self) -> String {
                self.inner.repr()
            }

            /// Convert results to pandas DataFrame
            ///
            /// The DataFrame has two columns, "node" with the node ids and "value" with
            /// the corresponding values.
            ///
            /// Returns:
            ///     DataFrame: the pandas DataFrame
            fn to_df<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
                let pandas = PyModule::import(py, "pandas")?;
                let columns = PyDict::new(py);
                columns.set_item("node", self.inner.nodes().id())?;
                columns.set_item("value", self.values())?;
                pandas.call_method("DataFrame", (columns,), None)
            }
        }
    };
}

#[macro_export]
macro_rules! impl_node_state_group_by_ops {
    ($name:ident, $value:ty) => {
        #[pymethods]
        impl $name {
            /// Group by value
            ///
            /// Returns:
            ///     NodeGroups: The grouped nodes
            fn groups(&self) -> NodeGroups<$value, DynamicGraph> {
                self.inner.groups()
            }
        }
    };
}

#[macro_export]
macro_rules! impl_node_state_ord_ops {
    ($name:ident, $inner_type:ty, $to_owned:expr, $computed:literal, $py_value:literal, $ops:ident, $sort_doc:literal, $skip_doc:literal) => {
        #[pymethods]
        impl $name {
            #[doc = concat!("Sort by value", $sort_doc)]
            ///
            /// Arguments:
            ///     reverse (bool): If `True`, sort in descending order, otherwise ascending. Defaults to False.
            ///
            /// Returns:
            #[doc = concat!("     ", $computed, ": Sorted node state")]
            #[pyo3(signature = (reverse = false))]
            fn sorted<'a>(&'a self, reverse: bool) -> <$inner_type as NodeStateOps<'a, 'static>>::OutputType { //NodeState<'static, $value, DynamicGraph> {
                $ops::sort_by_values(&self.inner, reverse)
            }

            #[doc = concat!("Compute the k largest values", $skip_doc)]
            ///
            /// Arguments:
            ///     k (int): The number of values to return
            ///
            /// Returns:
            #[doc = concat!("     ", $computed, ": The k largest values as a node state")]
            fn top_k<'a>(&'a self, k: usize) -> <$inner_type as NodeStateOps<'a, 'static>>::OutputType { //NodeState<'static, $value, DynamicGraph> {
                $ops::top_k(&self.inner, k)
            }

            #[doc = concat!("Compute the k smallest values", $skip_doc)]
            ///
            /// Arguments:
            ///     k (int): The number of values to return
            ///
            /// Returns:
            #[doc = concat!("     ", $computed, ": The k smallest values as a node state")]
            fn bottom_k<'a>(&'a self, k: usize) -> <$inner_type as NodeStateOps<'a, 'static>>::OutputType { //NodeState<'static, $value, DynamicGraph> {
                $ops::bottom_k(&self.inner, k)
            }

            #[doc = concat!("Return smallest value and corresponding node", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[Tuple[Node, ", $py_value,"]]: The Node and minimum value or `None` if empty")]
            fn min_item(&self) -> Option<(NodeView<'static, DynamicGraph>, <$inner_type as NodeStateOps<'_, 'static>>::OwnedValue)> {
                $ops::min_item(&self.inner)
                    .map(|(n, v)| (n.cloned(), ($to_owned)(v)))
            }

            #[doc = concat!("Return the minimum value", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[", $py_value, "]: The minimum value or `None` if empty")]
            fn min(&self) -> Option<<$inner_type as NodeStateOps<'_, 'static>>::OwnedValue> {
                $ops::min(&self.inner).map($to_owned)
            }

            #[doc = concat!("Return largest value and corresponding node", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[Tuple[Node, ", $py_value,"]]: The Node and maximum value or `None` if empty")]
            fn max_item(&self) -> Option<(NodeView<'static, DynamicGraph>, <$inner_type as NodeStateOps<'_, 'static>>::OwnedValue)> {
                $ops::max_item(&self.inner)
                    .map(|(n, v)| (n.cloned(), ($to_owned)(v)))
            }

            #[doc = concat!("Return the maximum value", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[", $py_value, "]: The maximum value or `None` if empty")]
            fn max(&self) -> Option<<$inner_type as NodeStateOps<'_, 'static>>::OwnedValue> {
                $ops::max(&self.inner).map($to_owned)
            }

            #[doc = concat!("Return the median value (the upper of the two middle values for an even count)", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[", $py_value, "]: The median value or `None` if empty")]
            fn median(&self) -> Option<<$inner_type as NodeStateOps<'_, 'static>>::OwnedValue> {
                $ops::median(&self.inner).map($to_owned)
            }

            #[doc = concat!("Return median value and corresponding node", $skip_doc)]
            ///
            /// Returns:
            #[doc = concat!("     Optional[Tuple[Node, ", $py_value,"]]: The median value or `None` if empty")]
            fn median_item(&self) -> Option<(NodeView<'static, DynamicGraph>, <$inner_type as NodeStateOps<'_, 'static>>::OwnedValue)> {
                $ops::median_item(&self.inner)
                    .map(|(n, v)| (n.cloned(), ($to_owned)(v)))
            }

        }
    };
}

macro_rules! impl_node_state_num_ops {
    ($name:ident, $value:ty, $py_value:literal) => {
        #[pymethods]
        impl $name {
            /// Sum of values over all nodes. An integer total that overflows wraps around,
            /// as in numpy.
            ///
            /// Returns:
            #[doc = concat!("     ", $py_value, ": the sum, or 0 if empty")]
            fn sum(&self) -> $value {
                self.inner.sum()
            }

            /// Mean of values over all nodes
            ///
            /// Returns:
            ///     float: mean value, or NaN if empty
            fn mean(&self) -> f64 {
                self.inner.mean()
            }
        }
    };
}

#[macro_export]
macro_rules! impl_lazy_node_state {
    ($(#[$meta:meta])* $name:ident<$op:ty>, $computed:literal, $py_value:literal) => {
        $(#[$meta])*
        #[pyclass(module = "raphtory.node_state", frozen)]
        pub struct $name {
            inner: LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, DynNodeFilter<'static>>,
        }

        impl $name {
            pub fn inner(
                &self,
            ) -> &LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, DynNodeFilter<'static>> {
                &self.inner
            }
        }

        #[pymethods]
        impl $name {
            /// Compute all values and return the result as a node state
            ///
            /// Returns:
            #[doc = concat!("     ", $computed, ": the computed values")]
            fn compute(&self) -> NodeState<'static, <$op as NodeOp>::Output, DynamicGraph> {
                self.inner.compute()
            }

            /// Compute all values and return the result as an arrow-backed node state
            ///
            /// Returns:
            ///     OutputNodeState: the computed values
            fn arrow_compute(&self) -> Result<OutputTypedNodeState<'static, DynamicGraph>, GraphError> {
                Ok(self.inner.arrow_compute()?.to_output_nodestate())
            }

            /// Compute all values and return the result as a list
            ///
            /// Returns:
            #[doc = concat!("     list[", $py_value, "]", ": all values as a list")]
            fn collect(&self) -> Vec<<$op as NodeOp>::Output> {
                self.inner.collect()
            }
        }

        impl_node_state_ops!(
            $name,
            <$op as NodeOp>::Output,
            LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, DynNodeFilter<'static>>,
            |v: <$op as NodeOp>::Output| v,
            $computed,
            $py_value
        );

        impl<F: IntoDynNodeOp + NodeFilterOp + 'static>
            From<LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, F>> for $name
        {
            fn from(inner: LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, F>) -> Self {
                $name {
                    inner: inner.into_dyn(),
                }
            }
        }

        impl<'py, F: IntoDynNodeOp + NodeFilterOp + 'static> pyo3::IntoPyObject<'py>
            for LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, F>
        {
            type Target = $name;
            type Output = Bound<'py, Self::Target>;
            type Error = <Self::Target as pyo3::IntoPyObject<'py>>::Error;

            fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
                $name::from(self).into_pyobject(py)
            }
        }

        impl<'py> FromPyObject<'_, 'py>
            for LazyNodeState<'static, $op, DynamicGraph, DynamicGraph, DynNodeFilter<'static>>
        {
            type Error = PyErr;
            fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
                Ok(ob.cast::<$name>()?.get().inner().clone())
            }
        }
    };
}

#[macro_export]
macro_rules! impl_node_state {
    ($name:ident<$value:ty>, $computed:literal, $py_value:literal) => {
        #[doc = concat!("A computed state holding one `", $py_value, "` value per node.")]
        #[pyclass(module = "raphtory.node_state", frozen)]
        pub struct $name {
            inner: NodeState<'static, $value, DynamicGraph>,
        }

        impl $name {
            pub fn inner(&self) -> &NodeState<'static, $value, DynamicGraph> {
                &self.inner
            }
        }

        impl_node_state_ops!(
            $name,
            $value,
            NodeState<'static, $value, DynamicGraph>,
            |v: &$value| v.clone(),
            $computed,
            $py_value
        );

        impl From<NodeState<'static, $value, DynamicGraph>> for $name {
            fn from(inner: NodeState<'static, $value, DynamicGraph>) -> Self {
                $name { inner }
            }
        }

        impl<'py> pyo3::IntoPyObject<'py> for NodeState<'static, $value, DynamicGraph> {
            type Target = $name;
            type Output = Bound<'py, Self::Target>;
            type Error = <Self::Target as pyo3::IntoPyObject<'py>>::Error;

            fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
                $name::from(self).into_pyobject(py)
            }
        }

        impl<'py> FromPyObject<'_, 'py> for NodeState<'static, $value, DynamicGraph> {
            type Error = PyErr;
            fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
                Ok(ob.cast::<$name>()?.get().inner().clone())
            }
        }
    };
}

#[macro_export]
macro_rules! impl_lazy_node_state_ord {
    ($(#[$meta:meta])* $name:ident<$value:ty>, $computed:literal, $py_value:literal) => {
        impl_lazy_node_state_ord!(
            $(#[$meta])* $name<$value>, $computed, $py_value, OrderedNodeStateOps, "", ""
        );
    };
    ($(#[$meta:meta])* $name:ident<$value:ty>, $computed:literal, $py_value:literal, optional) => {
        impl_lazy_node_state_ord!(
            $(#[$meta])* $name<$value>,
            $computed,
            $py_value,
            OptionalOrderedNodeStateOps,
            " (missing values come last, in either order)",
            " (missing values are left out)"
        );
    };
    ($(#[$meta:meta])* $name:ident<$value:ty>, $computed:literal, $py_value:literal, $ops:ident, $sort_doc:literal, $skip_doc:literal) => {
        impl_lazy_node_state!($(#[$meta])* $name<$value>, $computed, $py_value);
        impl_node_state_ord_ops!(
            $name,
            LazyNodeState<'static, $value, DynamicGraph, DynamicGraph, DynNodeFilter<'static>>, //<$value as NodeOp>::Output,
            |v: <$value as NodeOp>::Output| v,
            $computed,
            $py_value,
            $ops,
            $sort_doc,
            $skip_doc
        );
    };
}

#[macro_export]
macro_rules! impl_node_state_ord {
    ($name:ident<$value:ty>, $computed:literal, $py_value:literal) => {
        impl_node_state_ord!(
            $name<$value>,
            $computed,
            $py_value,
            OrderedNodeStateOps,
            "",
            ""
        );
    };
    ($name:ident<$value:ty>, $computed:literal, $py_value:literal, optional) => {
        impl_node_state_ord!(
            $name<$value>,
            $computed,
            $py_value,
            OptionalOrderedNodeStateOps,
            " (missing values come last, in either order)",
            " (missing values are left out)"
        );
    };
    ($name:ident<$value:ty>, $computed:literal, $py_value:literal, $ops:ident, $sort_doc:literal, $skip_doc:literal) => {
        impl_node_state!($name<$value>, $computed, $py_value);
        impl_node_state_ord_ops!(
            $name,
            NodeState<'static, $value, DynamicGraph>,
            |v: &$value| v.clone(),
            $computed,
            $py_value,
            $ops,
            $sort_doc,
            $skip_doc
        );
    };
}

macro_rules! impl_lazy_node_state_num {
    ($(#[$meta:meta])* $name:ident<$value:ty>, $computed:literal, $py_value:literal) => {
        impl_lazy_node_state_ord!($(#[$meta])* $name<$value>, $computed, $py_value);
        impl_node_state_num_ops!($name, <$value as NodeOp>::Output, $py_value);
    };
}

macro_rules! impl_node_state_num {
    ($name:ident<$value:ty>, $computed:literal, $py_value:literal) => {
        impl_node_state_ord!($name<$value>, $computed, $py_value);
        impl_node_state_num_ops!($name, $value, $py_value);
    };
}

impl_lazy_node_state_num!(
    /// A lazy view over the degree of each node.
    DegreeView<ops::Degree<DynamicGraph>>,
    "NodeStateUsize",
    "int"
);
impl_node_state_group_by_ops!(DegreeView, usize);
impl_node_state_num!(NodeStateUsize<usize>, "NodeStateUsize", "int");
impl_node_state_group_by_ops!(NodeStateUsize, usize);
impl_lazy_node_state_ord!(
    /// A lazy view over the id of each node.
    IdView<ops::Id>,
    "NodeStateGID",
    "GID"
);
impl_node_state_ord!(NodeStateGID<GID>, "NodeStateGID", "GID");

impl_node_state_ord!(
    NodeStateOptionEventTime<Option<EventTime>>,
    "NodeStateOptionEventTime",
    "Optional[EventTime]",
    optional
);
impl_node_state_group_by_ops!(NodeStateOptionEventTime, Option<EventTime>);

impl_node_state_ord!(
    NodeStateOptionI64<Option<i64>>,
    "NodeStateOptionI64",
    "Optional[int]",
    optional
);
impl_node_state_group_by_ops!(NodeStateOptionI64, Option<i64>);
impl_node_state_ord!(
    NodeStateOptionUsize<Option<usize>>,
    "NodeStateOptionUsize",
    "Optional[int]",
    optional
); // usize gets converted to int in python
impl_node_state_group_by_ops!(NodeStateOptionUsize, Option<usize>);

impl_lazy_node_state_ord!(
    /// A lazy view over the name of each node.
    NameView<ops::Name>,
    "NodeStateString",
    "str"
);
impl_node_state_group_by_ops!(NameView, String);
impl_node_state_ord!(NodeStateString<String>, "NodeStateString", "str");
impl_node_state_group_by_ops!(NodeStateString, String);

impl_node_state_ord!(
    NodeStateOptionDateTime<Option<DateTime<Utc>>>,
    "NodeStateOptionDateTime",
    "Optional[datetime]",
    optional
);
impl_node_state_group_by_ops!(NodeStateOptionDateTime, Option<DateTime<Utc>>);

impl_lazy_node_state_num!(
    /// A lazy view over the number of edge events of each node.
    EdgeHistoryCountView<ops::EdgeHistoryCount<DynamicGraph>>,
    "NodeStateUsize",
    "int"
);
impl_lazy_node_state_ord!(
    /// A lazy view over the node type of each node.
    NodeTypeView<ops::Type>,
    "NodeStateOptionStr",
    "Optional[str]",
    optional
);
impl_node_state_group_by_ops!(NodeTypeView, Option<ArcStr>);
impl_node_state_ord!(
    NodeStateOptionStr<Option<ArcStr>>,
    "NodeStateOptionStr",
    "Optional[str]",
    optional
);
impl_node_state_group_by_ops!(NodeStateOptionStr, Option<ArcStr>);
impl_node_state_ord!(
    NodeStateOptionF64<Option<f64>>,
    "NodeStateOptionF64",
    "Optional[float]",
    optional
);
