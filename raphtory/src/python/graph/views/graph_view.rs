//! The API for querying a view of the graph in a read-only state
use crate::{
    db::{
        api::{
            properties::{Metadata, Properties},
            view::{
                internal::{DynamicGraph, IntoDynHop, IntoDynamic, MaterializedGraph},
                LayerOps, StaticGraphViewOps,
            },
        },
        graph::{
            edge::EdgeView,
            edges::Edges,
            graph::graph_equal,
            node::NodeView,
            nodes::Nodes,
            views::{
                cached_view::CachedView,
                layer_graph::LayeredGraph,
                node_subgraph::{NodeSubgraph, UnfilteredSubgraph},
                valid_graph::ValidGraph,
                window_graph::WindowedGraph,
            },
        },
    },
    errors::GraphError,
    prelude::*,
    python::{
        types::repr::{Repr, StructReprBuilder},
        utils::PyNodeRef,
    },
    serialise::SaveFormat,
};
use pyo3::{exceptions::PyValueError, prelude::*, types::PyBytes, Borrowed};
use raphtory_api::{core::storage::arc_str::ArcStr, python::timeindex::PyOptionalEventTime};
use std::path::PathBuf;

impl<'py> IntoPyObject<'py> for MaterializedGraph {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            MaterializedGraph::EventGraph(g) => g.into_pyobject(py).map(|b| b.into_any()),
            MaterializedGraph::PersistentGraph(g) => g.into_pyobject(py).map(|b| b.into_any()),
        }
    }
}

impl<'py> IntoPyObject<'py> for DynamicGraph {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py> FromPyObject<'_, 'py> for DynamicGraph {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        Ok(ob.extract::<PyRef<PyGraphView>>()?.graph.clone())
    }
}

impl<'py> FromPyObject<'_, 'py> for SaveFormat {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        match ob.extract::<&str>()? {
            "folder" => Ok(SaveFormat::Folder),
            "zip" => Ok(SaveFormat::Zip),
            other => Err(PyValueError::new_err(format!(
                "format must be \"folder\" or \"zip\", not {other:?}"
            ))),
        }
    }
}
/// A read-only view of a graph, restricted by time, layer, node set or filter.

#[pyclass(
    name = "GraphView",
    frozen,
    subclass,
    module = "raphtory",
    from_py_object
)]
#[derive(Clone)]
#[repr(C)]
pub struct PyGraphView {
    pub graph: DynamicGraph,
}

impl_timeops!(PyGraphView, graph, DynamicGraph, "GraphView");
impl_filter_ops!(PyGraphView<DynamicGraph>, graph, "GraphView");
impl_layerops!(PyGraphView, graph, DynamicGraph, "GraphView");

/// A read-only view of a graph, restricted by time, layer, node set or filter.
impl<G: StaticGraphViewOps + IntoDynamic> From<G> for PyGraphView {
    fn from(value: G) -> Self {
        PyGraphView {
            graph: value.into_dynamic(),
        }
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for WindowedGraph<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for LayeredGraph<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for UnfilteredSubgraph<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for NodeSubgraph<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for CachedView<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

impl<'py, G: StaticGraphViewOps + IntoDynamic> IntoPyObject<'py> for ValidGraph<G> {
    type Target = PyGraphView;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphView::from(self).into_pyobject(py)
    }
}

/// The API for querying a view of the graph in a read-only state
#[pymethods]
impl PyGraphView {
    /// Return the names of all the layers in the graph.
    ///
    /// Returns:
    ///     list[str]: the names of all layers in the graph
    #[getter]
    pub fn unique_layers(&self) -> Vec<ArcStr> {
        self.graph.unique_layers().collect()
    }

    //******  Metrics APIs ******//

    /// Time entry of the earliest activity in the graph
    ///
    /// Returns:
    ///     OptionalEventTime: the time entry of the earliest activity in the graph
    #[getter]
    pub fn earliest_time(&self) -> PyOptionalEventTime {
        self.graph.earliest_time().into()
    }

    /// Time entry of the latest activity in the graph
    ///
    /// Returns:
    ///     OptionalEventTime: the time entry of the latest activity in the graph
    #[getter]
    pub fn latest_time(&self) -> PyOptionalEventTime {
        self.graph.latest_time().into()
    }

    /// Time entry of the earliest edge activity in the graph
    ///
    /// Unlike `earliest_time`, this ignores node-only and graph-property
    /// events, so it answers when this graph first had an edge.
    ///
    /// Returns:
    ///     OptionalEventTime: the time entry of the earliest edge activity, or
    ///         empty if the view has no edges
    #[getter]
    pub fn earliest_edge_time(&self) -> PyOptionalEventTime {
        self.graph.earliest_edge_time().into()
    }

    /// Time entry of the latest edge activity in the graph
    ///
    /// Returns:
    ///     OptionalEventTime: the time entry of the latest edge activity, or
    ///         empty if the view has no edges
    #[getter]
    pub fn latest_edge_time(&self) -> PyOptionalEventTime {
        self.graph.latest_edge_time().into()
    }

    /// Number of edges in the graph
    ///
    /// Returns:
    ///    int: the number of edges in the graph
    pub fn count_edges(&self) -> usize {
        self.graph.count_edges()
    }

    /// Number of edge updates (exploded edges) in the graph.
    ///
    /// Returns:
    ///    int: the number of temporal edges in the graph
    pub fn count_temporal_edges(&self) -> usize {
        self.graph.count_temporal_edges()
    }

    /// Number of nodes in the graph
    ///
    /// Returns:
    ///   int: the number of nodes in the graph
    pub fn count_nodes(&self) -> usize {
        self.graph.count_nodes()
    }

    /// Returns true if the graph contains the specified node
    ///
    /// Arguments:
    ///    id (NodeInput): the node id
    ///
    /// Returns:
    ///   bool: true if the graph contains the specified node, false otherwise
    pub fn has_node(&self, id: PyNodeRef) -> bool {
        self.graph.has_node(id)
    }

    /// Returns true if the graph contains the specified edge
    ///
    /// Arguments:
    ///   src (NodeInput): the source node id
    ///   dst (NodeInput): the destination node id
    ///
    /// Returns:
    ///     bool: true if the graph contains the specified edge, false otherwise
    #[pyo3(signature = (src, dst))]
    pub fn has_edge(&self, src: PyNodeRef, dst: PyNodeRef) -> bool {
        self.graph.has_edge(src, dst)
    }

    //******  Getter APIs ******//

    /// Gets the node with the specified id
    ///
    /// Arguments:
    ///   id (NodeInput): the node id
    ///
    /// Returns:
    ///     Optional[Node]: the node with the specified id, or None if the node does not exist
    pub fn node(&self, id: PyNodeRef) -> Option<NodeView<'static, DynamicGraph>> {
        self.graph.node(id)
    }

    /// Gets the nodes in the graph
    ///
    /// Returns:
    ///   Nodes: the nodes in the graph
    #[getter]
    pub fn nodes(&self) -> Nodes<'static, DynamicGraph> {
        self.graph.nodes()
    }

    /// Gets the edge with the specified source and destination nodes
    ///
    /// Arguments:
    ///     src (NodeInput): the source node id
    ///     dst (NodeInput): the destination node id
    ///
    /// Returns:
    ///     Optional[Edge]: the edge with the specified source and destination nodes, or None if the edge does not exist
    #[pyo3(signature = (src, dst))]
    pub fn edge(&self, src: PyNodeRef, dst: PyNodeRef) -> Option<EdgeView<DynamicGraph>> {
        self.graph.edge(src, dst)
    }

    /// Gets all edges in the graph
    ///
    /// Returns:
    ///   Edges: the edges in the graph
    #[getter]
    pub fn edges(&self) -> Edges<'static, DynamicGraph> {
        self.graph.edges()
    }

    /// Get all graph properties
    ///
    ///
    /// Returns:
    ///     Properties: Properties paired with their names
    #[getter]
    fn properties(&self) -> Properties<DynamicGraph> {
        self.graph.properties()
    }

    /// Get all graph metadata
    ///
    ///
    /// Returns:
    ///     Metadata: The metadata.
    #[getter]
    fn metadata(&self) -> Metadata<'static, DynamicGraph> {
        self.graph.metadata()
    }

    /// Returns a subgraph given a set of nodes
    ///
    /// Arguments:
    ///   nodes (list[NodeInput]): set of nodes
    ///
    /// Returns:
    ///    GraphView: Returns the subgraph
    fn subgraph(&self, nodes: Vec<PyNodeRef>) -> NodeSubgraph<DynamicGraph> {
        self.graph.subgraph(nodes)
    }

    /// Return a view of the graph that only includes valid edges
    ///
    /// Note:
    ///
    ///     The semantics for `valid` depend on the time semantics of the underlying graph.
    ///     In the case of a persistent graph, an edge is valid if its last update is an addition.
    ///     In the case of an event graph, an edge is valid if it has at least one addition event.
    ///
    /// Returns:
    ///     GraphView: The filtered graph
    fn valid(&self) -> ValidGraph<DynamicGraph> {
        self.graph.valid()
    }

    /// Applies the filters to the graph and retains the node ids and the edge ids
    /// in the graph that satisfy the filters.
    /// Creates bitsets per layer for nodes and edges.
    ///
    /// Returns:
    ///   GraphView: Returns the masked graph
    fn cache_view(&self) -> CachedView<DynamicGraph> {
        self.graph.cache_view()
    }

    /// Returns a subgraph filtered by node types given a set of node types
    ///
    /// Arguments:
    ///   node_types (list[str]): set of node types
    ///
    /// Returns:
    ///    GraphView: Returns the subgraph
    fn subgraph_node_types(&self, node_types: Vec<ArcStr>) -> PyGraphView {
        let subgraph = self.graph.subgraph_node_types(node_types);
        let dyn_graph = subgraph.into_dyn_hop();
        PyGraphView::from(dyn_graph)
    }

    /// Returns a subgraph given a set of nodes that are excluded from the subgraph
    ///
    /// Arguments:
    ///   nodes (list[NodeInput]): set of nodes
    ///
    /// Returns:
    ///    GraphView: Returns the subgraph
    fn exclude_nodes(&self, nodes: Vec<PyNodeRef>) -> NodeSubgraph<DynamicGraph> {
        self.graph.exclude_nodes(nodes)
    }

    /// Returns a 'materialized' clone of the graph view - i.e. a new graph with a
    /// copy of the data seen within the view instead of just a mask over the original graph.
    ///
    /// Returns:
    ///    Union[Graph, PersistentGraph]: Returns a graph clone of the same kind as the source graph
    fn materialize(&self) -> Result<MaterializedGraph, GraphError> {
        self.graph.materialize()
    }

    /// Materializes the graph view into a folder on disk.
    ///
    /// Arguments:
    ///     path (str | PathLike): destination folder for the materialised graph.
    ///
    /// Returns:
    ///     Union[Graph, PersistentGraph]: the materialised graph at `path`, of the same kind as the source graph.
    fn materialize_at(&self, path: PathBuf) -> Result<MaterializedGraph, GraphError> {
        self.graph.materialize_at(&path)
    }

    /// Saves the graph or view at `path`, as parquet tables, or returns them as bytes. A view saves
    /// only what it shows.
    ///
    /// Arguments:
    ///     path (str | PathLike, optional): where to save. It must not exist yet, or be an empty folder. If not given, the zip file is returned as bytes instead.
    ///     format (Literal["folder", "zip"], optional): "folder" for a folder of files, "zip" for the same files in a single zip file. If not given, a `path` ending in ".zip" is saved as a zip and any other `path` as a folder.
    ///
    /// Returns:
    ///     Optional[bytes]: the zip file when `path` is not given, None otherwise.
    #[pyo3(signature = (path = None, format = None))]
    fn save<'py>(
        &self,
        py: Python<'py>,
        path: Option<PathBuf>,
        format: Option<SaveFormat>,
    ) -> Result<Option<Bound<'py, PyBytes>>, GraphError> {
        let Some(path) = path else {
            if format == Some(SaveFormat::Folder) {
                return Err(PyValueError::new_err("saving as a folder needs a `path`").into());
            }
            let bytes = py.detach(|| self.graph.save_to_bytes())?;
            return Ok(Some(PyBytes::new(py, &bytes)));
        };
        py.detach(|| match format {
            Some(format) => self.graph.save_with_format(&path, format),
            None => self.graph.save(&path),
        })?;
        Ok(None)
    }

    /// Displays the graph
    pub fn __repr__(&self) -> String {
        self.repr()
    }

    pub fn __eq__(&self, other: &Self) -> bool {
        graph_equal(&self.graph.clone(), &other.graph.clone())
    }
}

impl Repr for PyGraphView {
    fn repr(&self) -> String {
        if self.properties().is_empty() {
            StructReprBuilder::new("Graph")
                .add_field("number_of_nodes", self.graph.count_nodes())
                .add_field("number_of_edges", self.graph.count_edges())
                .add_field(
                    "number_of_temporal_edges",
                    self.graph.count_temporal_edges(),
                )
                .add_field("earliest_time", self.earliest_time().repr())
                .add_field("latest_time", self.latest_time().repr())
                .finish()
        } else {
            StructReprBuilder::new("Graph")
                .add_field("number_of_nodes", self.graph.count_nodes())
                .add_field("number_of_edges", self.graph.count_edges())
                .add_field(
                    "number_of_temporal_edges",
                    self.graph.count_temporal_edges(),
                )
                .add_field("earliest_time", self.earliest_time().repr())
                .add_field("latest_time", self.latest_time().repr())
                .add_field("properties", self.properties())
                .finish()
        }
    }
}

/// Document template argument of `GraphView.vectorise`: `True` to use the default template,
/// `False` to skip the entity type, or a custom (minijinja) template string.
#[derive(FromPyObject)]
pub enum TemplateConfig {
    Bool(bool),
    String(String),
    // re-enable the code below to be able to customise the erro message
    // #[pyo3(transparent)]
    // CatchAll(Bound<'py, PyAny>), // This extraction never fails
}

impl TemplateConfig {
    pub fn get_template_or(self, default: &str) -> Option<String> {
        match self {
            Self::Bool(vectorise) => {
                if vectorise {
                    Some(default.to_owned())
                } else {
                    None
                }
            }
            Self::String(custom_template) => Some(custom_template),
        }
    }

    pub fn is_disabled(&self) -> bool {
        matches!(self, Self::Bool(false))
    }
}
