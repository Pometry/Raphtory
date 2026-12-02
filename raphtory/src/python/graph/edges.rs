use crate::{
    api::core::storage::timeindex::AsTime,
    db::{
        api::{
            properties::internal::EdgePropertySchemaOps,
            view::{
                DynamicGraph, IntoDynBoxed, IntoDynHop, IntoDynamic, Select, StaticGraphViewOps,
            },
        },
        graph::{
            edge::EdgeView,
            edges::{DynEdgeItem, EdgeItem, Edges, NestedEdges},
        },
    },
    errors::GraphError,
    prelude::*,
    python::{
        filter::filter_expr::PyFilterExpr,
        graph::{
            history::{HistoryIterable, NestedHistoryIterable},
            properties::{MetadataListList, MetadataView, PropertiesView, PyNestedPropsIterable},
            sorting::PyEdgeSortBy,
        },
        types::{
            repr::{iterator_repr, Repr},
            wrappers::iterables::{
                ArcStringIterable, ArcStringVecIterable, BoolIterable, EventTimeIterable,
                GIDGIDIterable, NestedArcStringIterable, NestedArcStringVecIterable,
                NestedBoolIterable, NestedEventTimeIterable, NestedGIDGIDIterable,
                NestedOptionEventTimeIterable, OptionEventTimeIterable,
            },
        },
        utils::export::{create_row, extract_properties, get_column_names_from_props},
    },
};
use pyo3::{prelude::*, types::PyDict, Py, PyAny};
use raphtory_api::core::storage::arc_str::ArcStr;
use raphtory_storage::core_ops::CoreGraphOps;
use rayon::{iter::IntoParallelIterator, prelude::*};
use std::collections::HashMap;

/// A list of edges that can be iterated over.
#[pyclass(name = "Edges", module = "raphtory", frozen)]
pub struct PyEdges {
    edges: Edges<'static, DynamicGraph, DynEdgeItem>,
}

impl_edgeviewops!(
    PyEdges,
    edges,
    Edges<'static, DynamicGraph, DynEdgeItem>,
    "Edges",
    "Edges",
    "PathFromNode"
);
impl_iterable_mixin!(
    PyEdges,
    edges,
    Vec<EdgeView<DynamicGraph>>,
    "list[Edge]",
    "edge",
    |edges: &Edges<'static, DynamicGraph, DynEdgeItem>| edges.clone().into_iter()
);

impl<'graph, G: GraphViewOps<'graph>, K: EdgeItem> Repr for Edges<'graph, G, K> {
    fn repr(&self) -> String {
        format!("Edges({})", iterator_repr(self.iter()))
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic, K: EdgeItem> IntoPyObject<'py>
    for Edges<'static, G, K>
where
    Edges<'static, DynamicGraph, DynEdgeItem>: From<Edges<'static, DynamicGraph, K>>,
{
    type Target = PyEdges;
    type Output = Bound<'py, PyEdges>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyEdges::from(self).into_pyobject(py)
    }
}

impl<G: StaticGraphViewOps + IntoDynamic, K: EdgeItem> From<Edges<'static, G, K>> for PyEdges
where
    Edges<'static, DynamicGraph, DynEdgeItem>: From<Edges<'static, DynamicGraph, K>>,
{
    fn from(value: Edges<'static, G, K>) -> Self {
        Self {
            edges: value.into_dyn().into(),
        }
    }
}

#[pymethods]
impl PyEdges {
    fn __getitem__(&self, filter: PyFilterExpr) -> PyResult<PyEdges> {
        let r = self.edges.select(filter)?;
        Ok(PyEdges::from(r))
    }

    /// Reorder this collection by an ordered list of sort keys. Multi-key
    /// sort is lexicographic (ties on key 1 break to key 2).
    ///
    /// Arguments:
    ///     sort_bys (list[EdgeSortBy]): the ordered sort keys.
    ///
    /// Returns:
    ///     Edges: a new collection in the sorted order.
    fn sorted(&self, sort_bys: Vec<PyEdgeSortBy>) -> PyEdges {
        let sort_bys: Vec<_> = sort_bys.into_iter().map(|s| s.inner).collect();
        PyEdges::from(self.edges.sorted(&sort_bys))
    }

    /// Returns the earliest time of the edges.
    ///
    /// Returns:
    ///     OptionEventTimeIterable: Iterable of `EventTime`s.
    #[getter]
    fn earliest_time(&self) -> OptionEventTimeIterable {
        let edges = self.edges.clone();
        (move || edges.earliest_time()).into()
    }

    /// Returns the latest times of the edges.
    ///
    /// Returns:
    ///     OptionEventTimeIterable: Iterable of `EventTime`s.
    #[getter]
    fn latest_time(&self) -> OptionEventTimeIterable {
        let edges = self.edges.clone();
        (move || edges.latest_time()).into()
    }

    /// Returns the times of exploded edges
    ///
    /// Returns:
    ///   EventTimeIterable: Iterable of `EventTime`s.
    #[getter]
    fn time(&self) -> Result<EventTimeIterable, GraphError> {
        match self.edges.time().next() {
            Some(Err(err)) => Err(err),
            _ => {
                let edges = self.edges.clone();
                Ok((move || edges.time().map(|t| t.unwrap())).into())
            }
        }
    }

    /// Returns all properties of the edges
    ///
    /// Returns:
    ///     PropertiesView: The properties, with one value per entity for each key.
    #[getter]
    fn properties(&self) -> PropertiesView {
        let edges = self.edges.clone();
        (move || edges.properties()).into()
    }

    /// Returns all the metadata of the edges
    ///
    /// Returns:
    ///     MetadataView: The metadata, with one value per entity for each key.
    #[getter]
    fn metadata(&self) -> MetadataView {
        let edges = self.edges.clone();
        (move || edges.metadata()).into()
    }

    /// Returns all ids of the edges.
    ///
    /// Returns:
    ///     GIDGIDIterable: The id of each node.
    #[getter]
    fn id(&self) -> GIDGIDIterable {
        let edges = self.edges.clone();
        (move || edges.id()).into()
    }

    /// Returns a history object for each edge containing time entries for when the edge is added or change to the edge is made.
    ///
    /// Returns:
    ///    HistoryIterable: An iterable of history objects, one for each edge.
    #[getter]
    fn history(&self) -> HistoryIterable {
        let edges = self.edges.clone();
        (move || edges.history().map(|history| history.into_arc_dyn())).into()
    }

    /// Returns a history object for each edge containing their deletion times.
    ///
    /// Returns:
    ///    HistoryIterable: An iterable of history objects, one for each edge.
    #[getter]
    fn deletions(&self) -> HistoryIterable {
        let edges = self.edges.clone();
        (move || edges.deletions().map(|history| history.into_arc_dyn())).into()
    }

    /// Check if the edges are valid.
    ///
    /// Note:
    ///     In the case of a persistent graph, an edge is valid if its last update is an addition.
    ///     In the case of an event graph, an edge is valid if it has at least one addition event.
    ///
    /// Returns:
    ///     BoolIterable: One boolean per edge.
    fn is_valid(&self) -> BoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_valid()).into()
    }

    /// Check if the edges are active (there is at least one update during this time).
    ///
    /// Returns:
    ///     BoolIterable: One boolean per edge.
    fn is_active(&self) -> BoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_active()).into()
    }

    /// Check if the edges are on the same node.
    ///
    /// Returns:
    ///     BoolIterable: One boolean per edge.
    fn is_self_loop(&self) -> BoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_self_loop()).into()
    }

    /// Check if the edges are deleted.
    ///
    /// Returns:
    ///     BoolIterable: One boolean per edge.
    fn is_deleted(&self) -> BoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_deleted()).into()
    }

    /// The layer name of each exploded edge (from `explode()` or `explode_layers()`).
    ///
    /// Returns:
    ///  ArcStringIterable: The layer name of each edge.
    ///
    /// Raises:
    ///     GraphError: If the edge has not been exploded; use `layer_names` instead.
    #[getter]
    fn layer_name(&self) -> Result<ArcStringIterable, GraphError> {
        match self.edges.layer_name().next() {
            Some(Err(err)) => Err(err),
            _ => {
                let edges = self.edges.clone();
                Ok((move || edges.layer_name().map(|layer| layer.unwrap())).into())
            }
        }
    }

    /// Returns the names of the layers the edges belong to.
    ///
    /// Returns:
    ///   ArcStringVecIterable: The layer names of each edge.
    #[getter]
    fn layer_names(&self) -> ArcStringVecIterable {
        let edges = self.edges.clone();
        (move || edges.layer_names()).into()
    }

    /// Converts the graph's edges into a Pandas DataFrame.
    ///
    /// This method will create a DataFrame with the following columns:
    /// - "src": The source node of the edge.
    /// - "dst": The destination node of the edge.
    /// - "layer": The layer of the edge.
    /// - one column per property and metadata name; a name used for both gets `<name>_temporal` and `<name>_metadata` columns.
    /// - "update_history": The update history of the edge.
    ///
    /// Args:
    ///     include_property_history (bool): A boolean, if set to `True`, the history of each property is included, if `False`, only the latest value is shown. Ignored if exploded. Defaults to True.
    ///     convert_datetime (bool): A boolean, if set to `True` will convert the timestamp to python datetimes. Defaults to False.
    ///     explode (bool): A boolean, if set to `True`, will explode each edge update into its own row. Defaults to False.
    ///
    /// Returns:
    ///     DataFrame: If successful, this PyObject will be a Pandas DataFrame.
    #[pyo3(signature = (include_property_history = true, convert_datetime = false, explode = false))]
    pub fn to_df(
        &self,
        include_property_history: bool,
        convert_datetime: bool,
        mut explode: bool,
    ) -> PyResult<Py<PyAny>> {
        let mut column_names = vec![
            String::from("src"),
            String::from("dst"),
            String::from("layer"),
        ];
        // the ids the view shows, so a key it hides gets no column
        let graph = &self.edges.base_graph;
        let is_prop_both_temp_and_const = get_column_names_from_props(
            &mut column_names,
            graph.edge_meta(),
            graph.edge_visible_temporal_prop_ids(),
            graph.edge_visible_metadata_ids(),
        );

        let mut edges = self.edges.explode_layers();
        if explode {
            edges = self.edges.explode_layers().explode();
        }

        explode = explode
            || edges
                .iter()
                .next()
                .filter(|e| e.edge.time().is_some())
                .is_some();

        let edge_tuples: Vec<_> = edges
            .collect()
            .into_par_iter()
            .flat_map(|item| {
                let mut properties_map: HashMap<String, Prop> = HashMap::new();
                let mut prop_time_dict: HashMap<i64, HashMap<String, Prop>> = HashMap::new();

                extract_properties(
                    include_property_history,
                    convert_datetime,
                    explode,
                    &column_names,
                    &is_prop_both_temp_and_const,
                    &item.properties(),
                    &item.metadata(),
                    &mut properties_map,
                    &mut prop_time_dict,
                    item.start().map(|t| t.t()).unwrap_or(0),
                );

                let row_header: Vec<Prop> = vec![
                    Prop::Str(item.src().name().into()),
                    Prop::Str(item.dst().name().into()),
                    Prop::from(item.layer_name().unwrap_or(ArcStr::from(""))),
                ];

                let start_point = 3;
                let history = item.history().t().collect();

                create_row(
                    convert_datetime,
                    explode,
                    &column_names,
                    properties_map,
                    prop_time_dict,
                    row_header,
                    start_point,
                    history,
                )
            })
            .collect();

        Python::attach(|py| {
            let pandas = PyModule::import(py, "pandas")?;
            let kwargs = PyDict::new(py);
            kwargs.set_item("columns", column_names)?;
            Ok(pandas
                .call_method("DataFrame", (edge_tuples,), Some(&kwargs))?
                .unbind())
        })
    }
}

impl Repr for PyEdges {
    fn repr(&self) -> String {
        self.edges.repr()
    }
}

/// A list of edges per node.
#[pyclass(name = "NestedEdges", module = "raphtory")]
pub struct PyNestedEdges {
    edges: NestedEdges<'static, DynamicGraph, DynEdgeItem>,
}

impl_edgeviewops!(
    PyNestedEdges,
    edges,
    NestedEdges<'static, DynamicGraph, DynEdgeItem>,
    "NestedEdges",
    "NestedEdges",
    "PathFromGraph"
);
impl_iterable_mixin!(
    PyNestedEdges,
    edges,
    Vec<Vec<EdgeView<DynamicGraph>>>,
    "list[list[Edge]]",
    "edge"
);

impl<'py, G: StaticGraphViewOps + IntoDynamic, K: EdgeItem> IntoPyObject<'py>
    for NestedEdges<'static, G, K>
where
    NestedEdges<'static, DynamicGraph, DynEdgeItem>: From<NestedEdges<'static, DynamicGraph, K>>,
{
    type Target = PyNestedEdges;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let edges = self.into_dyn_hop().into();
        PyNestedEdges { edges }.into_pyobject(py)
    }
}

impl<'graph, G: GraphViewOps<'graph>, K: EdgeItem> Repr for NestedEdges<'graph, G, K> {
    fn repr(&self) -> String {
        format!("NestedEdges({})", iterator_repr(self.iter()))
    }
}

impl<G: StaticGraphViewOps + IntoDynamic, K: EdgeItem> From<NestedEdges<'static, G, K>>
    for PyNestedEdges
where
    NestedEdges<'static, DynamicGraph, DynEdgeItem>: From<NestedEdges<'static, DynamicGraph, K>>,
{
    fn from(value: NestedEdges<'static, G, K>) -> Self {
        Self {
            edges: value.into_dyn().into(),
        }
    }
}

#[pymethods]
impl PyNestedEdges {
    fn __getitem__(&self, filter: PyFilterExpr) -> PyResult<PyNestedEdges> {
        let r = self.edges.select(filter)?;
        Ok(PyNestedEdges::from(r))
    }

    /// Returns the earliest time of the edges.
    ///
    /// Returns:
    ///     NestedOptionEventTimeIterable: A nested iterable of `EventTime`s.
    #[getter]
    fn earliest_time(&self) -> NestedOptionEventTimeIterable {
        let edges = self.edges.clone();
        (move || edges.earliest_time()).into()
    }

    /// Returns the latest time of the edges.
    ///
    /// Returns:
    ///     NestedOptionEventTimeIterable: A nested iterable of `EventTime`s.
    #[getter]
    fn latest_time(&self) -> NestedOptionEventTimeIterable {
        let edges = self.edges.clone();
        (move || edges.latest_time()).into()
    }

    /// Returns the times of exploded edges.
    ///
    /// Returns:
    ///     NestedEventTimeIterable: A nested iterable of `EventTime`s.
    ///
    /// Raises:
    ///     GraphError: If a graph error occurs (e.g. the edges are not exploded).
    #[getter]
    fn time(&self) -> Result<NestedEventTimeIterable, GraphError> {
        match self.edges.time().flatten().next() {
            Some(Err(err)) => Err(err),
            _ => {
                let edges = self.edges.clone();
                Ok((move || {
                    edges
                        .time()
                        .map(|t_iter| t_iter.map(|t| t.unwrap()).into_dyn_boxed())
                        .into_dyn_boxed()
                })
                .into())
            }
        }
    }

    /// The layer name of each exploded edge (from `explode()` or `explode_layers()`).
    ///
    /// Returns:
    ///     NestedArcStringIterable: The layer name of each edge.
    ///
    /// Raises:
    ///     GraphError: If the edge has not been exploded; use `layer_names` instead.
    #[getter]
    fn layer_name(&self) -> Result<NestedArcStringIterable, GraphError> {
        match self.edges.layer_name().flatten().next() {
            Some(Err(err)) => Err(err),
            _ => {
                let edges = self.edges.clone();
                Ok((move || {
                    edges
                        .layer_name()
                        .map(|layer_name_iter| {
                            layer_name_iter
                                .map(|layer_name| layer_name.unwrap())
                                .into_dyn_boxed()
                        })
                        .into_dyn_boxed()
                })
                .into())
            }
        }
    }

    /// Returns the names of the layers the edges belong to.
    ///
    /// Returns:
    ///     NestedArcStringVecIterable: The layer names of each edge.
    #[getter]
    fn layer_names(&self) -> NestedArcStringVecIterable {
        let edges = self.edges.clone();
        (move || edges.layer_names()).into()
    }

    // FIXME: needs a view that allows indexing into the properties
    /// Returns all properties of the edges
    ///
    /// Returns:
    ///     PyNestedPropsIterable: The properties, with one value per entity for each key.
    #[getter]
    fn properties(&self) -> PyNestedPropsIterable {
        let edges = self.edges.clone();
        (move || edges.properties()).into()
    }

    /// Get a view of the metadata only.
    ///
    /// Returns:
    ///     MetadataListList: The metadata, with one value per entity for each key.
    #[getter]
    pub fn metadata(&self) -> MetadataListList {
        let edges = self.edges.clone();
        (move || edges.metadata()).into()
    }

    /// Returns all ids of the edges.
    ///
    /// Returns:
    ///     NestedGIDGIDIterable: The id of each node.
    #[getter]
    fn id(&self) -> NestedGIDGIDIterable {
        let edges = self.edges.clone();
        (move || edges.id()).into()
    }

    /// Returns a history object for each edge containing time entries for when the edge is added or change to the edge is made.
    ///
    /// Returns:
    ///     NestedHistoryIterable: A nested iterable of history objects, one for each edge.
    #[getter]
    fn history(&self) -> NestedHistoryIterable {
        let edges = self.edges.clone();
        (move || {
            edges
                .history()
                .map(|history_iter| history_iter.map(|history| history.into_arc_dyn()))
        })
        .into()
    }

    /// Returns a history object for each edge containing their deletion times.
    ///
    /// Returns:
    ///     NestedHistoryIterable: A nested iterable of history objects, one for each edge.
    #[getter]
    fn deletions(&self) -> NestedHistoryIterable {
        let edges = self.edges.clone();
        (move || {
            edges
                .deletions()
                .map(|history_iter| history_iter.map(|history| history.into_arc_dyn()))
        })
        .into()
    }

    /// Check if the edges are valid.
    ///
    /// Note:
    ///     In the case of a persistent graph, an edge is valid if its last update is an addition.
    ///     In the case of an event graph, an edge is valid if it has at least one addition event.
    ///
    /// Returns:
    ///     NestedBoolIterable: One boolean per edge.
    fn is_valid(&self) -> NestedBoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_valid()).into()
    }

    /// Check if the edges are active (there is at least one update during this time).
    ///
    /// Returns:
    ///     NestedBoolIterable: One boolean per edge.
    fn is_active(&self) -> NestedBoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_active()).into()
    }

    /// Check if the edges are on the same node.
    ///
    /// Returns:
    ///     NestedBoolIterable: One boolean per edge.
    fn is_self_loop(&self) -> NestedBoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_self_loop()).into()
    }

    /// Check if edges are deleted.
    ///
    /// Returns:
    ///     NestedBoolIterable: One boolean per edge.
    fn is_deleted(&self) -> NestedBoolIterable {
        let edges = self.edges.clone();
        (move || edges.is_deleted()).into()
    }
}
