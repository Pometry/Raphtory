//! The edge module contains the PyEdge class, which is used to represent edges in the graph and
//! provides access to the edge's properties and nodes.
//!
//! The PyEdge class also provides access to the perspective APIs, which allow the user to view the
//! edge as it existed at a particular point in time, or as it existed over a particular time range.
//!
use crate::{
    db::{
        api::{
            properties::{Metadata, Properties},
            view::{
                internal::{DynamicGraph, Immutable, IntoDynamic, MaterializedGraph, Static},
                StaticGraphViewOps,
            },
        },
        graph::{edge::EdgeView, views::deletion_graph::PersistentGraph},
    },
    errors::GraphError,
    prelude::*,
    python::{graph::history::PyHistory, types::repr::Repr},
};
use indexmap::IndexMap;
use itertools::Itertools;
use pyo3::prelude::*;
use raphtory_api::{
    core::{
        entities::GID,
        storage::{arc_str::ArcStr, timeindex::EventTime},
    },
    python::timeindex::{EventTimeComponent, PyOptionalEventTime},
};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    ops::Deref,
};

/// An edge in the graph: a directed connection between two nodes.
#[pyclass(name = "Edge", subclass, module = "raphtory", frozen, from_py_object)]
#[derive(Clone)]
pub struct PyEdge {
    pub edge: EdgeView<DynamicGraph>,
}

/// An edge of a `Graph` or `PersistentGraph` that can be updated, as returned by `add_edge()` and `edge()`.
#[pyclass(name="MutableEdge", extends=PyEdge, module="raphtory", frozen)]
pub struct PyMutableEdge {
    pub edge: EdgeView<MaterializedGraph>,
}

impl PyMutableEdge {
    fn new_bound<G: Into<MaterializedGraph> + StaticGraphViewOps + Static>(
        edge: EdgeView<G>,
        py: Python,
    ) -> PyResult<Bound<Self>> {
        Bound::new(py, (PyMutableEdge::from(edge.clone()), PyEdge::from(edge)))
    }
}

impl<G: StaticGraphViewOps + IntoDynamic> From<EdgeView<G>> for PyEdge {
    fn from(value: EdgeView<G>) -> Self {
        let graph = value.graph.into_dynamic();
        let edge = value.edge;
        Self {
            edge: EdgeView { graph, edge },
        }
    }
}

impl<G: StaticGraphViewOps + IntoDynamic + Static> From<EdgeView<G>> for EdgeView<DynamicGraph> {
    fn from(value: EdgeView<G>) -> Self {
        EdgeView {
            graph: value.graph.into_dynamic(),
            edge: value.edge,
        }
    }
}

impl<'py> IntoPyObject<'py> for EdgeView<&DynamicGraph> {
    type Target = PyEdge;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        self.cloned().into_pyobject(py)
    }
}

impl<G: Into<MaterializedGraph> + StaticGraphViewOps> From<EdgeView<G>> for PyMutableEdge {
    fn from(value: EdgeView<G>) -> Self {
        let edge = EdgeView {
            graph: value.graph.into(),
            edge: value.edge,
        };

        Self { edge }
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic + Immutable> IntoPyObject<'py> for EdgeView<G> {
    type Target = PyEdge;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyEdge::from(self).into_pyobject(py)
    }
}

impl<'py> IntoPyObject<'py> for EdgeView<Graph> {
    type Target = PyMutableEdge;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyMutableEdge::new_bound(self, py)
    }
}

impl<'py> IntoPyObject<'py> for EdgeView<PersistentGraph> {
    type Target = PyMutableEdge;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyMutableEdge::new_bound(self, py)
    }
}

impl<'py> IntoPyObject<'py> for EdgeView<MaterializedGraph> {
    type Target = PyMutableEdge;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Bound::new(py, (PyMutableEdge::from(self.clone()), PyEdge::from(self)))
    }
}
impl_edgeviewops!(
    PyEdge,
    edge,
    EdgeView<DynamicGraph>,
    "Edge",
    "Edges",
    "Node"
);

/// An edge in the graph: a directed connection between two nodes.
#[pymethods]
impl PyEdge {
    /// Returns true if the value of this edge is equal to the value of the specified edge or false otherwise.
    fn __eq__(&self, other: Bound<PyEdge>) -> bool {
        self.edge == other.get().edge
    }

    /// Returns true if the value of this edge is not equal to the value of the specified edge or false otherwise.
    fn __ne__(&self, other: Bound<PyEdge>) -> bool {
        self.edge != other.get().edge
    }

    /// Returns true if the value of this edge is less than the value of the specified edge or false otherwise.
    fn __lt__(&self, other: Bound<PyEdge>) -> bool {
        self.edge < other.get().edge
    }

    /// Returns true if the value of this edge is less than or equal to the value of the specified edge or false otherwise.
    fn __le__(&self, other: Bound<PyEdge>) -> bool {
        self.edge <= other.get().edge
    }

    /// Returns true if the value of this edge is greater than the value of the specified edge or false otherwise.
    fn __gt__(&self, other: Bound<PyEdge>) -> bool {
        self.edge > other.get().edge
    }

    /// Returns true if the value of this edge is greater than or equal to the value of the specified edge or false otherwise.
    fn __ge__(&self, other: Bound<PyEdge>) -> bool {
        self.edge >= other.get().edge
    }

    /// Returns the hash of the edge and edge properties.
    ///
    /// Returns:
    ///   int: A hash of the edge.
    pub fn __hash__(&self) -> u64 {
        let mut s = DefaultHasher::new();
        self.edge.hash(&mut s);
        s.finish()
    }

    /// The id of the edge.
    ///
    /// Returns:
    ///     tuple[GID, GID]: The ids of the source and destination nodes.
    #[getter]
    pub fn id(&self) -> (GID, GID) {
        self.edge.id()
    }

    /// Returns a history object with EventTime entries for when an edge is added or change to an edge is made.
    ///
    /// Returns:
    ///    History:  A history object containing temporal entries about the edge
    #[getter]
    pub fn history(&self) -> PyHistory {
        self.edge.history().into_arc_dyn().into()
    }

    /// Returns a history object with EventTime entries for an edge's deletion times.
    ///
    /// Returns:
    ///    History:  A history object containing time entries about the edge's deletions
    #[getter]
    pub fn deletions(&self) -> PyHistory {
        self.edge.deletions().into_arc_dyn().into()
    }

    /// Check if the edge is valid.
    ///
    /// Note:
    ///     In the case of a persistent graph, an edge is valid if its last update is an addition.
    ///     In the case of an event graph, an edge is valid if it has at least one addition event.
    ///
    /// Returns:
    ///     bool: `True` if the edge is valid.
    pub fn is_valid(&self) -> bool {
        self.edge.is_valid()
    }

    /// Check if the edge is currently active (has at least one update within this period).
    /// Returns:
    ///     bool: `True` if it has at least one update in the view.
    pub fn is_active(&self) -> bool {
        self.edge.is_active()
    }

    /// Check if the edge is currently deleted
    /// Returns:
    ///     bool: `True` if the edge is deleted.
    pub fn is_deleted(&self) -> bool {
        self.edge.is_deleted()
    }

    /// Check if the edge is on the same node
    /// Returns:
    ///     bool: `True` if the source and destination are the same node.
    pub fn is_self_loop(&self) -> bool {
        self.edge.is_self_loop()
    }

    /// Returns a view of the properties of the edge.
    ///
    /// Returns:
    ///   Properties: Properties on the Edge.
    #[getter]
    pub fn properties(&self) -> Properties<EdgeView<DynamicGraph>> {
        self.edge.properties()
    }

    /// Gets the metadata of an edge
    ///
    /// Returns:
    ///     Metadata: The metadata.
    #[getter]
    pub fn metadata(&self) -> Metadata<'static, EdgeView<DynamicGraph>> {
        self.edge.metadata()
    }

    /// Gets the earliest time of an edge.
    ///
    /// Returns:
    ///     OptionalEventTime: The earliest time of an edge
    #[getter]
    pub fn earliest_time(&self) -> PyOptionalEventTime {
        self.edge.earliest_time().into()
    }

    /// Gets the latest time of an edge.
    ///
    /// Returns:
    ///     OptionalEventTime: The latest time of an edge
    #[getter]
    pub fn latest_time(&self) -> PyOptionalEventTime {
        self.edge.latest_time().into()
    }

    /// Gets the time of an exploded edge.
    ///
    /// Returns:
    ///     EventTime: The time of an exploded edge
    ///
    /// Raises:
    ///     GraphError: If the edge has not been exploded.
    #[getter]
    pub fn time(&self) -> Result<EventTime, GraphError> {
        self.edge.time()
    }

    /// Gets the names of the layers this edge belongs to.
    ///
    /// Returns:
    ///     List[str]:  The name of the layer
    #[getter]
    pub fn layer_names(&self) -> Vec<ArcStr> {
        self.edge.layer_names()
    }

    /// The name of the layer of an exploded edge (from `explode()` or `explode_layers()`).
    ///
    /// Returns:
    ///     str: The name of the layer.
    ///
    /// Raises:
    ///     GraphError: If the edge has not been exploded; use `layer_names` instead.
    #[getter]
    pub fn layer_name(&self) -> Result<ArcStr, GraphError> {
        self.edge.layer_name()
    }
}

impl Repr for PyEdge {
    fn repr(&self) -> String {
        self.edge.repr()
    }
}

impl<'graph, G: GraphViewOps<'graph>> Repr for EdgeView<G> {
    fn repr(&self) -> String {
        let properties: String = self
            .properties()
            .iter()
            .map(|(k, v)| format!("{}: {}", k.deref(), v.repr()))
            .join(", ");

        let source = self.src().name();
        let target = self.dst().name();
        let earliest_time = self.earliest_time().repr();
        let latest_time = self.latest_time().repr();
        let layer_names = self.layer_names().into_iter().take(11).collect_vec();
        let layer_names_prev = if layer_names.len() < 11 {
            layer_names.join(", ")
        } else {
            layer_names[0..10].join(",") + ", ..."
        };

        if properties.is_empty() {
            format!(
                "Edge(source={}, target={}, earliest_time={}, latest_time={}, layer(s)=[{}])",
                source.trim_matches('"'),
                target.trim_matches('"'),
                earliest_time,
                latest_time,
                layer_names_prev
            )
        } else {
            format!(
                "Edge(source={}, target={}, earliest_time={}, latest_time={}, properties={{{}}}, layer(s)=[{}])",
                source.trim_matches('"'),
                target.trim_matches('"'),
                earliest_time,
                latest_time,
                properties,
                layer_names_prev
            )
        }
    }
}

impl Repr for PyMutableEdge {
    fn repr(&self) -> String {
        self.edge.repr()
    }
}
#[pymethods]
impl PyMutableEdge {
    /// Add updates to an edge in the graph at a specified time.
    /// This function allows for the addition of property updates to an edge within the graph. The updates are time-stamped, meaning they are applied at the specified time.
    ///
    /// Arguments:
    ///    t (UpdateTimeInput): The timestamp at which the updates should be applied.
    ///    properties (PropInput, optional): A dictionary of properties to update.
    ///    layer (str, optional): The layer you want these properties to be added on to.
    ///    event_id (int, optional): The optional integer which will be used as an event id
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (t, properties=None, layer=None, event_id=None))]
    fn add_updates(
        &self,
        t: EventTimeComponent,
        properties: Option<IndexMap<String, Prop>>,
        layer: Option<&str>,
        event_id: Option<usize>,
    ) -> Result<(), GraphError> {
        match event_id {
            None => self
                .edge
                .add_updates(t, properties.unwrap_or_default(), layer),
            Some(event_id) => {
                self.edge
                    .add_updates((t, event_id), properties.unwrap_or_default(), layer)
            }
        }
    }

    /// Mark the edge as deleted at the specified time.
    ///
    /// Arguments:
    ///     t (UpdateTimeInput): The timestamp at which the deletion should be applied.
    ///     layer (str, optional): The layer you want the deletion applied to.
    ///     event_id (int, optional): The event id for the deletion's time entry.
    ///
    /// Returns:
    ///     None:
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (t, layer=None, event_id=None))]
    fn delete(
        &self,
        t: EventTimeComponent,
        layer: Option<&str>,
        event_id: Option<usize>,
    ) -> Result<(), GraphError> {
        match event_id {
            None => self.edge.delete(t, layer),
            Some(index) => self.edge.delete((t, index), layer),
        }
    }

    /// Add metadata to an edge in the graph.
    ///
    /// Arguments:
    ///     metadata (PropInput): The metadata to add.
    ///     layer (str, optional): The layer you want these properties to be added on to.
    ///
    /// Returns:
    ///     None:
    #[pyo3(signature = (metadata, layer=None))]
    fn add_metadata(
        &self,
        metadata: IndexMap<String, Prop>,
        layer: Option<&str>,
    ) -> Result<(), GraphError> {
        self.edge.add_metadata(metadata, layer)
    }

    /// Update metadata of an edge in the graph overwriting existing values.
    ///
    /// Arguments:
    ///     metadata (PropInput): The metadata to set.
    ///     layer (str, optional): The layer you want these properties to be added on to.
    ///
    /// Returns:
    ///     None:
    #[pyo3(signature = (metadata, layer=None))]
    pub fn update_metadata(
        &self,
        metadata: IndexMap<String, Prop>,
        layer: Option<&str>,
    ) -> Result<(), GraphError> {
        self.edge.update_metadata(metadata, layer)
    }

    fn __repr__(&self) -> String {
        self.repr()
    }
}
