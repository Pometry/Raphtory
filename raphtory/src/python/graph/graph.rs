//! Defines the `Graph` struct, which represents a raphtory graph in memory.
//!
//! This is the base class used to create a temporal graph, add nodes and edges,
//! create windows, and query the graph with a variety of algorithms.
//! In Python, this class wraps around the rust graph.
use crate::{
    algorithms::components::LargestConnectedComponent,
    arrow_loader::df_loaders::edges::ColumnNames,
    db::{
        api::view::internal::{DynamicGraph, IntoDynamic, MaterializedGraph},
        graph::{edge::EdgeView, node::NodeView, views::node_subgraph::NodeSubgraph},
    },
    errors::GraphError,
    io::parquet_loaders::*,
    prelude::*,
    python::{
        config::PyArgs,
        graph::{
            edge::PyEdge,
            graph_with_deletions::PyPersistentGraph,
            io::arrow_loaders::{
                convert_py_prop_args, convert_py_schema, is_csv_path,
                load_edge_metadata_from_arrow_c_stream, load_edge_metadata_from_csv_path,
                load_edges_from_arrow_c_stream, load_edges_from_csv_path,
                load_node_metadata_from_arrow_c_stream, load_node_metadata_from_csv_path,
                load_nodes_from_arrow_c_stream, load_nodes_from_csv_path, CsvReadOptions,
            },
            node::PyNode,
            views::graph_view::PyGraphView,
        },
        types::iterable::FromIterable,
        utils::PyNodeRef,
    },
    serialise::{is_saved_graph, StableDecode, StableEncode},
};
use indexmap::IndexMap;
use pyo3::{
    exceptions::PyValueError,
    prelude::*,
    pybacked::{PyBackedBytes, PyBackedStr},
    types::PyDict,
    Borrowed,
};
use raphtory_api::{
    core::{
        entities::GID,
        storage::{arc_str::ArcStr, graph_folder::GraphFolder},
    },
    python::timeindex::EventTimeComponent,
};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{
    collections::HashMap,
    fmt::{Debug, Formatter},
    path::PathBuf,
    sync::Arc,
};

/// A temporal graph with event semantics.
///
/// Arguments:
///     path (str | PathLike, optional): The path for persisting the graph (only works with disk storage enabled)
///     config (dict[str, Any], optional): The configuration options for the graph
#[derive(Clone)]
#[pyclass(name = "Graph", extends = PyGraphView, module = "raphtory", frozen, from_py_object)]
pub struct PyGraph {
    pub graph: Graph,
}

impl_serialise!(PyGraph, graph: Graph, "Graph");

impl Debug for PyGraph {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.graph)
    }
}

impl From<Graph> for PyGraph {
    fn from(value: Graph) -> Self {
        Self { graph: value }
    }
}

impl From<PyGraph> for MaterializedGraph {
    fn from(value: PyGraph) -> Self {
        value.graph.into()
    }
}

impl From<PyPersistentGraph> for MaterializedGraph {
    fn from(value: PyPersistentGraph) -> Self {
        value.graph.into()
    }
}

impl From<PyGraph> for Graph {
    fn from(value: PyGraph) -> Self {
        value.graph
    }
}

impl From<PyGraph> for DynamicGraph {
    fn from(value: PyGraph) -> Self {
        value.graph.into_dynamic()
    }
}

impl<'py> FromPyObject<'_, 'py> for MaterializedGraph {
    type Error = PyErr;
    fn extract(graph: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(graph) = graph.extract::<PyRef<PyGraph>>() {
            Ok(graph.graph.clone().into())
        } else if let Ok(graph) = graph.extract::<PyRef<PyPersistentGraph>>() {
            Ok(graph.graph.clone().into())
        } else {
            Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
                "Incorrect type, object is not a PyGraph or PyPersistentGraph".to_string(),
            ))
        }
    }
}

impl<'py> IntoPyObject<'py> for Graph {
    type Target = PyGraph;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Bound::new(py, (PyGraph::from(self.clone()), PyGraphView::from(self)))
    }
}

impl<'py> FromPyObject<'_, 'py> for Graph {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        let g = ob.cast::<PyGraph>()?.borrow();

        Ok(g.graph.clone())
    }
}

impl PyGraph {
    pub fn py_from_db_graph(db_graph: Graph) -> PyResult<Py<PyGraph>> {
        Python::attach(|py| {
            Py::new(
                py,
                (PyGraph::from(db_graph.clone()), PyGraphView::from(db_graph)),
            )
        })
    }
}

/// What `load` reads: a path, or the bytes returned by `save`.
pub enum LoadSource {
    Path(PathBuf),
    Bytes(PyBackedBytes),
}

impl<'py> FromPyObject<'_, 'py> for LoadSource {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        match ob.extract::<PyBackedBytes>() {
            Ok(bytes) => Ok(LoadSource::Bytes(bytes)),
            Err(_) => Ok(LoadSource::Path(ob.extract()?)),
        }
    }
}

#[pyclass(module = "raphtory", name = "_GraphEncoder", frozen)]
pub struct PyGraphEncoder;

#[pymethods]
impl PyGraphEncoder {
    #[new]
    fn new() -> Self {
        PyGraphEncoder
    }

    fn __call__(&self, bytes: Vec<u8>) -> Result<MaterializedGraph, GraphError> {
        MaterializedGraph::decode_from_bytes(&bytes)
    }
    fn __setstate__(&self) {}
    fn __getstate__(&self) {}
}

/// A temporal graph.
#[pymethods]
impl PyGraph {
    #[new]
    #[pyo3(signature = (path = None, config=None))]
    pub fn py_new(
        path: Option<PathBuf>,
        config: Option<PyArgs>,
    ) -> Result<PyClassInitializer<Self>, GraphError> {
        let graph = match path {
            None => match config {
                None => Graph::new(),
                Some(PyArgs(args)) => Graph::new_with_config(args)?,
            },
            Some(path) => match config {
                None => Graph::new_at_path(&path)?,
                Some(PyArgs(args)) => Graph::new_at_path_with_config(&path, args)?,
            },
        };
        Ok(PyClassInitializer::from(PyGraphView::from(graph.clone())).add_subclass(Self { graph }))
    }

    /// Load a graph: a disk graph or a graph written by `save` (as a folder, a zip file or bytes).
    /// A saved graph is loaded into memory, or into a new disk graph at `at`.
    ///
    /// Arguments:
    ///     source (str | PathLike | bytes): the path of the graph folder or zip file, or the bytes returned by `save`
    ///     config (dict[str, Any], optional): the config of the loaded graph. For a disk graph, it overrides the saved values
    ///                                (note that page sizes cannot be overridden; providing them raises an error)
    ///     read_only (bool): open as a read-only snapshot. Defaults to False.
    ///                       Multiple processes can hold a read-only handle to the same disk graph
    ///                       directory concurrently. Mutating the returned graph will fail.
    ///     at (str | PathLike, optional): for a saved graph, the folder to load it into as a disk graph, which must
    ///                                    be empty or not exist yet. Requires disk storage.
    ///
    /// Returns:
    ///     Graph: the loaded graph
    #[pyo3(signature = (source, config = None, read_only = false, at = None))]
    #[staticmethod]
    pub fn load(
        source: LoadSource,
        config: Option<PyArgs>,
        read_only: bool,
        at: Option<PathBuf>,
    ) -> Result<Graph, GraphError> {
        let path = match source {
            LoadSource::Bytes(bytes) => {
                let args = config.map(|PyArgs(args)| args).unwrap_or_default();
                let graph = match at {
                    Some(at) => Graph::decode_from_bytes_at(&bytes, &GraphFolder::from(at), args)?,
                    None => Graph::decode_from_bytes_with_config(&bytes, args)?,
                };
                return Ok(if read_only { graph.read_only() } else { graph });
            }
            LoadSource::Path(path) => path,
        };
        let folder = GraphFolder::from(&path);
        if is_saved_graph(&folder) {
            let args = config.map(|PyArgs(args)| args).unwrap_or_default();
            let graph = match at {
                Some(at) => Graph::decode_at(&folder, &GraphFolder::from(at), args)?,
                None => Graph::decode_with_config(&folder, args)?,
            };
            return Ok(if read_only { graph.read_only() } else { graph });
        }
        if at.is_some() {
            return Err(PyValueError::new_err(
                "`at` only applies to a graph written by `save`; a disk graph is opened in place",
            )
            .into());
        }
        match (config, read_only) {
            (None, false) => Graph::load(&path),
            (Some(PyArgs(args)), false) => Graph::load_with_config(&path, args),
            (None, true) => Graph::load_read_only(&path),
            (Some(PyArgs(args)), true) => Graph::load_read_only_with_config(&path, args),
        }
    }

    /// Trigger a flush of the underlying storage if disk storage is enabled
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    pub fn flush(&self) -> Result<(), GraphError> {
        self.graph.flush()
    }

    /// Trigger a compaction of the underlying storage segments if disk storage is enabled
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    pub fn vacuum(&self) -> Result<(), GraphError> {
        self.graph.vacuum()
    }

    /// Build secondary indexes over node property values to speed up
    /// property filters (equality, comparisons and string matching).
    ///
    /// The index describes the graph as of this call. Values written
    /// afterwards are still found, served by a scan beside the index, so
    /// answers stay correct and only the speed-up is lost for them until the
    /// next build; call this again after loading more data. Filters over
    /// properties the index does not cover fall back to a scan in the same
    /// way; an index only changes how fast they run.
    ///
    /// Arguments:
    ///     props (list[str], optional): the property names to index, replacing
    ///         any previously configured selection. The selection is saved
    ///         with the graph, so later builds reuse it; pass a different list
    ///         to change what the next build considers. Defaults to None,
    ///         which keeps the saved selection (or indexes every supported
    ///         property if none was ever set).
    ///     index_gid (bool, optional): also index each node's id. Defaults to False.
    ///         Filters over the id can then be served from the index instead
    ///         of a scan. The id has no property name, so it cannot be named
    ///         in `props`. Always takes effect and is saved with the graph.
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    #[pyo3(signature = (props = None, index_gid = false))]
    pub fn build_property_index(
        &self,
        props: Option<Vec<String>>,
        index_gid: bool,
    ) -> Result<(), GraphError> {
        self.graph
            .core_graph()
            .build_node_prop_index(props, index_gid)?;
        Ok(())
    }

    /// Choose which node properties later index builds consider, without
    /// building now.
    ///
    /// Arguments:
    ///     props (list[str], optional): the property names to index. An empty
    ///         list indexes nothing. Defaults to None, which restores
    ///         indexing every supported property — the way back after a
    ///         selection has been set.
    ///     index_gid (bool, optional): whether to index each node's id. Defaults to False.
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    #[pyo3(signature = (props = None, index_gid = false))]
    pub fn set_indexed_properties(
        &self,
        props: Option<Vec<String>>,
        index_gid: bool,
    ) -> Result<(), GraphError> {
        self.graph
            .core_graph()
            .set_indexed_node_props(props, index_gid)?;
        Ok(())
    }

    /// The node property names that index builds consider.
    ///
    /// Returns:
    ///     list[str]: the saved selection, or None when every supported
    ///         property is indexed.
    pub fn indexed_properties(&self) -> Option<Vec<String>> {
        self.graph.core_graph().indexed_node_props()
    }

    /// Whether index builds cover each node's id.
    ///
    /// Returns:
    ///     bool: True when the node id is indexed.
    pub fn indexed_gid(&self) -> bool {
        self.graph.core_graph().indexed_gid()
    }

    /// Whether the index is built and up-to-date
    ///
    /// Returns:
    ///     bool: True when the index is up-to-date
    pub fn index_serves(&self) -> bool {
        self.graph.core_graph().index_serves()
    }

    /// Return a read-only handle to this graph.
    ///
    /// Mutations on the returned graph (``add_node``, ``add_edge``,
    /// ``add_metadata``, etc.) raise an error containing ``"locked"``.
    /// The underlying data is shared with the original handle — this is
    /// not a snapshot.
    ///
    /// .. warning::
    ///     While this handle is live, the original graph cannot be
    ///     mutated either: writes from it will block on the read locks
    ///     held by this handle. Drop the read-only handle (``del ro``)
    ///     before mutating the original.
    ///
    /// Returns:
    ///     Graph: a read-only handle to the same graph data.
    pub fn read_only(&self) -> Graph {
        self.graph.read_only()
    }

    fn __reduce__(&self) -> Result<(PyGraphEncoder, (Vec<u8>,)), GraphError> {
        let state = self.graph.encode_to_bytes()?;
        Ok((PyGraphEncoder, (state,)))
    }

    /// Persist graph to parquet files
    ///
    /// Arguments:
    ///     graph_dir (str | PathLike): the folder where the graph will be persisted as parquet
    ///
    /// Returns:
    ///     None:
    pub fn to_parquet(&self, graph_dir: PathBuf) -> Result<(), GraphError> {
        self.graph.encode(graph_dir)
    }

    /// Read graph from parquet files
    ///
    /// Arguments:
    ///    graph_dir (str | PathLike): the folder where the graph is stored as parquet
    ///
    /// Returns:
    ///   Graph: a view of the graph
    ///
    #[staticmethod]
    pub fn from_parquet(graph_dir: PathBuf) -> Result<Graph, GraphError> {
        Graph::decode(&graph_dir)
    }

    /// Adds a new node with the given id and properties to the graph.
    ///
    /// Arguments:
    ///    timestamp (UpdateTimeInput): The timestamp of the node.
    ///    id (str|int): The id of the node.
    ///    properties (PropInput, optional): The properties of the node.
    ///    node_type (str, optional): The optional string which will be used as a node type.
    ///    event_id (int, optional): The optional integer which will be used as an event id.
    ///    layer (str, optional): The optional string which will be used as a node layer.
    ///
    /// Returns:
    ///     MutableNode: The added node.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(
        signature = (timestamp, id, properties = None, node_type = None, event_id = None, layer = None)
    )]
    pub fn add_node(
        &self,
        timestamp: EventTimeComponent,
        id: GID,
        properties: Option<Bound<PyDict>>,
        node_type: Option<&str>,
        event_id: Option<usize>,
        layer: Option<&str>,
    ) -> Result<NodeView<'static, Graph>, GraphError> {
        let props = properties
            .into_iter()
            .flat_map(|map| {
                map.into_iter().map(|(k, v)| {
                    k.extract::<String>()
                        .and_then(|k| v.extract::<Prop>().map(move |v| (k, v)))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        match event_id {
            None => self.graph.add_node(timestamp, id, props, node_type, layer),
            Some(event_id) => {
                self.graph
                    .add_node((timestamp, event_id), id, props, node_type, layer)
            }
        }
    }

    /// Creates a new node with the given id and properties to the graph. It fails if the node already exists.
    ///
    /// Arguments:
    ///    timestamp (UpdateTimeInput): The timestamp of the node.
    ///    id (str|int): The id of the node.
    ///    properties (PropInput, optional): The properties of the node.
    ///    node_type (str, optional): The optional string which will be used as a node type.
    ///    event_id (int, optional): The optional integer which will be used as an event id.
    ///    layer (str, optional): The optional string which will be used as a layer.
    ///
    /// Returns:
    ///     MutableNode: The created node.
    ///
    /// Raises:
    ///     GraphError: If the node already exists or the operation fails.
    #[pyo3(signature = (timestamp, id, properties = None, node_type = None, event_id = None, layer = None))]
    pub fn create_node(
        &self,
        timestamp: EventTimeComponent,
        id: GID,
        properties: Option<IndexMap<String, Prop>>,
        node_type: Option<&str>,
        event_id: Option<usize>,
        layer: Option<&str>,
    ) -> Result<NodeView<'static, Graph>, GraphError> {
        match event_id {
            None => self.graph.create_node(
                timestamp,
                id,
                properties.unwrap_or_default(),
                node_type,
                layer,
            ),
            Some(event_id) => self.graph.create_node(
                (timestamp, event_id),
                id,
                properties.unwrap_or_default(),
                node_type,
                layer,
            ),
        }
    }

    /// Adds properties to the graph.
    ///
    /// Arguments:
    ///    timestamp (UpdateTimeInput): The timestamp of the temporal property.
    ///    properties (PropInput): The temporal properties of the graph.
    ///    event_id (int, optional): The optional integer which will be used as an event id.
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (timestamp, properties, event_id = None))]
    pub fn add_properties(
        &self,
        timestamp: EventTimeComponent,
        properties: IndexMap<String, Prop>,
        event_id: Option<usize>,
    ) -> Result<(), GraphError> {
        match event_id {
            None => self.graph.add_properties(timestamp, properties),
            Some(event_id) => self.graph.add_properties((timestamp, event_id), properties),
        }
    }

    /// Adds metadata to the graph.
    ///
    /// Arguments:
    ///     metadata (PropInput): The metadata to add.
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    pub fn add_metadata(&self, metadata: IndexMap<String, Prop>) -> Result<(), GraphError> {
        self.graph.add_metadata(metadata)
    }

    /// Updates metadata of the graph.
    ///
    /// Arguments:
    ///     metadata (PropInput): The metadata to set.
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    pub fn update_metadata(&self, metadata: IndexMap<String, Prop>) -> Result<(), GraphError> {
        self.graph.update_metadata(metadata)
    }

    /// Adds a new edge with the given source and destination nodes and properties to the graph.
    ///
    /// Arguments:
    ///    timestamp (UpdateTimeInput): The timestamp of the edge.
    ///    src (str|int): The id of the source node.
    ///    dst (str|int): The id of the destination node.
    ///    properties (PropInput, optional): The properties of the edge, as a dict of string and properties.
    ///    layer (str, optional): The layer of the edge.
    ///    event_id (int, optional): The optional integer which will be used as an event id.
    ///
    /// Returns:
    ///     MutableEdge: The added edge.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (timestamp, src, dst, properties = None, layer = None, event_id = None))]
    pub fn add_edge(
        &self,
        timestamp: EventTimeComponent,
        src: GID,
        dst: GID,
        properties: Option<IndexMap<String, Prop>>,
        layer: Option<&str>,
        event_id: Option<usize>,
    ) -> Result<EdgeView<Graph>, GraphError> {
        match event_id {
            None => self
                .graph
                .add_edge(timestamp, src, dst, properties.unwrap_or_default(), layer),
            Some(event_id) => self.graph.add_edge(
                (timestamp, event_id),
                src,
                dst,
                properties.unwrap_or_default(),
                layer,
            ),
        }
    }

    /// Deletes an edge given the timestamp, src and dst nodes and layer (optional).
    ///
    /// Arguments:
    ///   timestamp (UpdateTimeInput): The timestamp of the edge.
    ///   src (str | int): The id of the source node.
    ///   dst (str | int): The id of the destination node.
    ///   layer (str, optional): The layer of the edge.
    ///   event_id (int, optional): The optional integer which will be used as an event id.
    ///
    /// Returns:
    ///   MutableEdge: The deleted edge
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (timestamp, src, dst, layer = None, event_id = None))]
    pub fn delete_edge(
        &self,
        timestamp: EventTimeComponent,
        src: GID,
        dst: GID,
        layer: Option<&str>,
        event_id: Option<usize>,
    ) -> Result<EdgeView<Graph>, GraphError> {
        match event_id {
            None => self.graph.delete_edge(timestamp, src, dst, layer),
            Some(event_id) => self
                .graph
                .delete_edge((timestamp, event_id), src, dst, layer),
        }
    }

    /// Import a single node into the graph.
    ///
    /// Arguments:
    ///     node (Node): A Node object representing the node to be imported.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if the imported node already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported node and the existing node (in the graph).
    ///
    /// Returns:
    ///     Node: A node object if the node was successfully imported.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (node, merge = false))]
    pub fn import_node(
        &self,
        node: PyNode,
        merge: bool,
    ) -> Result<NodeView<'static, Graph>, GraphError> {
        self.graph.import_node(&node.node, merge)
    }

    /// Import a single node into the graph with new id.
    ///
    /// Arguments:
    ///     node (Node): A Node object representing the node to be imported.
    ///     new_id (str|int): The new node id.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if the imported node already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported node and the existing node (in the graph).
    ///
    /// Returns:
    ///     MutableNode: A node object if the node was successfully imported.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (node, new_id, merge = false))]
    pub fn import_node_as(
        &self,
        node: PyNode,
        new_id: GID,
        merge: bool,
    ) -> Result<NodeView<'static, Graph>, GraphError> {
        self.graph.import_node_as(&node.node, new_id, merge)
    }

    /// Import multiple nodes into the graph.
    ///
    /// Arguments:
    ///     nodes (List[Node]): A vector of Node objects representing the nodes to be imported.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if any of the imported nodes already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported nodes and the existing nodes (in the graph).
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (nodes, merge = false))]
    pub fn import_nodes(&self, nodes: FromIterable<PyNode>, merge: bool) -> Result<(), GraphError> {
        let node_views = nodes.iter().map(|node| &node.node);
        self.graph.import_nodes(node_views, merge)
    }

    /// Import multiple nodes into the graph with new ids.
    ///
    /// Arguments:
    ///     nodes (List[Node]): A vector of Node objects representing the nodes to be imported.
    ///     new_ids (List[str|int]): A list of node IDs to use for the imported nodes.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if any of the imported nodes already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported nodes and the existing nodes (in the graph).
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (nodes, new_ids, merge = false))]
    pub fn import_nodes_as(
        &self,
        nodes: Vec<PyNode>,
        new_ids: Vec<GID>,
        merge: bool,
    ) -> Result<(), GraphError> {
        let node_views = nodes.iter().map(|node| &node.node);
        self.graph.import_nodes_as(node_views, new_ids, merge)
    }

    /// Import a single edge into the graph.
    ///
    /// Arguments:
    ///     edge (Edge): A Edge object representing the edge to be imported.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if the imported edge already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported edge and the existing edge (in the graph).
    ///
    /// Returns:
    ///     MutableEdge: An Edge object if the edge was successfully imported.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (edge, merge = false))]
    pub fn import_edge(&self, edge: PyEdge, merge: bool) -> Result<EdgeView<Graph>, GraphError> {
        self.graph.import_edge(&edge.edge, merge)
    }

    /// Import a single edge into the graph with new id.
    ///
    /// Arguments:
    ///     edge (Edge): A Edge object representing the edge to be imported.
    ///     new_id (tuple) : The ID of the new edge. It's a tuple of the source and destination node ids.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if the imported edge already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported edge and the existing edge (in the graph).
    ///
    /// Returns:
    ///     Edge: An Edge object if the edge was successfully imported.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (edge, new_id, merge = false))]
    pub fn import_edge_as(
        &self,
        edge: PyEdge,
        new_id: (GID, GID),
        merge: bool,
    ) -> Result<EdgeView<Graph>, GraphError> {
        self.graph.import_edge_as(&edge.edge, new_id, merge)
    }

    /// Import multiple edges into the graph.
    ///
    /// Arguments:
    ///     edges (List[Edge]): A list of Edge objects representing the edges to be imported.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if any of the imported edges already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported edges and the existing edges (in the graph).
    ///
    /// Returns:
    ///     None: This function does not return a value, if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (edges, merge = false))]
    pub fn import_edges(&self, edges: FromIterable<PyEdge>, merge: bool) -> Result<(), GraphError> {
        let edge_views = edges.iter().map(|edge| &edge.edge);
        self.graph.import_edges(edge_views, merge)
    }

    /// Import multiple edges into the graph with new ids.
    ///
    /// Arguments:
    ///     edges (List[Edge]): A list of Edge objects representing the edges to be imported.
    ///     new_ids (List[Tuple[GID, GID]]): The IDs of the new edges. It's a vector of tuples of the source and destination node ids.
    ///     merge (bool): An optional boolean flag. Defaults to False.
    ///                   If merge is False, the function will return an error if any of the imported edges already exists in the graph.
    ///                   If merge is True, the function merges the histories of the imported edges and the existing edges (in the graph).
    ///
    /// Returns:
    ///     None: This function does not return a value if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(signature = (edges, new_ids, merge = false))]
    pub fn import_edges_as(
        &self,
        edges: Vec<PyEdge>,
        new_ids: Vec<(GID, GID)>,
        merge: bool,
    ) -> Result<(), GraphError> {
        let edge_views = edges.iter().map(|edge| &edge.edge);
        self.graph.import_edges_as(edge_views, new_ids, merge)
    }

    //FIXME: This is reimplemented here to get mutable views. If we switch the underlying graph to enum dispatch, this won't be necessary!
    /// Gets the node with the specified id
    ///
    /// Arguments:
    ///   id (str|int): the node id
    ///
    /// Returns:
    ///   Optional[MutableNode]: The node object with the specified id, or None if the node does not exist
    pub fn node(&self, id: PyNodeRef) -> Option<NodeView<'static, Graph>> {
        self.graph.node(id)
    }

    //FIXME: This is reimplemented here to get mutable views. If we switch the underlying graph to enum dispatch, this won't be necessary!
    /// Gets the edge with the specified source and destination nodes
    ///
    /// Arguments:
    ///     src (str|int): the source node id
    ///     dst (str|int): the destination node id
    ///
    /// Returns:
    ///     Optional[MutableEdge]: the edge with the specified source and destination nodes, or None if the edge does not exist
    #[pyo3(signature = (src, dst))]
    pub fn edge(&self, src: PyNodeRef, dst: PyNodeRef) -> Option<EdgeView<Graph>> {
        self.graph.edge(src, dst)
    }

    //******  Saving And Loading  ******//

    // Alternative constructors are tricky, see: https://gist.github.com/redshiftzero/648e4feeff3843ffd9924f13625f839c

    /// Returns all the node types in the graph.
    ///
    /// Returns:
    ///     List[str]: the node types
    pub fn get_all_node_types(&self) -> Vec<ArcStr> {
        self.graph.get_all_node_types()
    }

    /// Gives the large connected component of a graph.
    ///
    /// # Example Usage:
    /// g.largest_connected_component()
    ///
    /// Returns:
    ///     GraphView: sub-graph of the graph `g` containing the largest connected component
    ///
    pub fn largest_connected_component(&self) -> NodeSubgraph<Graph> {
        self.graph.largest_connected_component()
    }

    /// View graph with persistent semantics
    ///
    /// Returns:
    ///     PersistentGraph: the graph with persistent semantics applied
    pub fn persistent_graph(&self) -> PyResult<Py<PyPersistentGraph>> {
        PyPersistentGraph::py_from_db_graph(self.graph.persistent_graph())
    }

    /// View graph with event semantics
    ///
    /// Returns:
    ///     Graph: the graph with event semantics applied
    pub fn event_graph(&self) -> PyResult<Py<PyGraph>> {
        PyGraph::py_from_db_graph(self.graph.event_graph())
    }

    /// Load nodes into the graph from any data source that supports the ArrowStreamExportable protocol (by providing an __arrow_c_stream__() method),
    /// a path to a CSV or Parquet file, or a directory containing multiple CSV or Parquet files.
    /// The following are known to support the ArrowStreamExportable protocol: Pandas dataframes, FireDucks(.pandas) dataframes,
    /// Polars dataframes, Arrow tables, DuckDB (e.g. DuckDBPyRelation obtained from running an SQL query).
    ///
    /// Arguments:
    ///     data (Any): The data source containing the nodes.
    ///     time (str): The column name for the timestamps.
    ///     id (str): The column name for the node IDs.
    ///     node_type (str, optional): A value to use as the node type for all nodes. Cannot be used in combination with node_type_col. Defaults to None.
    ///     node_type_col (str, optional): The node type column name in a dataframe. Cannot be used in combination with node_type. Defaults to None.
    ///     properties (List[str], optional): List of node property column names. Defaults to None.
    ///     metadata (List[str], optional): List of node metadata column names. Defaults to None.
    ///     shared_metadata (PropInput, optional): A dictionary of metadata properties that will be added to every node. Defaults to None.
    ///     schema (list[tuple[str, DataType | PropType | str]] | dict[str, DataType | PropType | str], optional): A list of (column_name, column_type) tuples or dict of {"column_name": column_type} to cast columns to. Defaults to None.
    ///     csv_options (dict[str, str | bool], optional): A dictionary of CSV reading options such as delimiter, comment, escape, quote, and terminator characters, as well as allow_truncated_rows and has_header flags. Defaults to None.
    ///     event_id (str, optional): The column name for the secondary index. Defaults to None.
    ///     layer (str, optional): A value to use as the layer for all nodes. Cannot be used in combination with layer_col. Defaults to None.
    ///     layer_col (str, optional): The node layer column name in a dataframe. Cannot be used in combination with layer. Defaults to None.
    ///     batch_size (int, optional): Read parquet rows <batch_size> at a time. Only for parquet, ignored for other inputs
    ///
    /// Returns:
    ///     None: This function does not return a value if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(
        signature = (data, time, id, node_type = None, node_type_col = None, properties = None, metadata= None, shared_metadata = None, schema = None, csv_options = None, event_id = None, layer = None, layer_col = None, batch_size = None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn load_nodes(
        &self,
        data: &Bound<PyAny>,
        time: &str,
        id: &str,
        node_type: Option<&str>,
        node_type_col: Option<&str>,
        properties: Option<Vec<PyBackedStr>>,
        metadata: Option<Vec<PyBackedStr>>,
        shared_metadata: Option<HashMap<String, Prop>>,
        schema: Option<Bound<PyAny>>,
        csv_options: Option<CsvReadOptions>,
        event_id: Option<&str>,
        layer: Option<&str>,
        layer_col: Option<&str>,
        batch_size: Option<usize>,
    ) -> Result<(), GraphError> {
        let properties = convert_py_prop_args(properties.as_deref()).unwrap_or_default();
        let metadata = convert_py_prop_args(metadata.as_deref()).unwrap_or_default();
        let column_schema = convert_py_schema(schema)?;
        if data.hasattr("__arrow_c_stream__")? {
            load_nodes_from_arrow_c_stream(
                &self.graph,
                data,
                time,
                id,
                node_type,
                node_type_col,
                &properties,
                &metadata,
                shared_metadata.as_ref(),
                layer,
                layer_col,
                column_schema,
                event_id,
            )
        } else if let Ok(path) = data.extract::<PathBuf>() {
            // extracting PathBuf handles Strings too
            let is_parquet = is_parquet_path(&path)?;
            let is_csv = is_csv_path(&path)?;

            // fail before loading anything at all to avoid loading partial data
            if !is_csv && csv_options.is_some() {
                return Err(GraphError::from(PyValueError::new_err(format!(
                    "CSV options were passed but no CSV files were detected at {}.",
                    path.display()
                ))));
            }

            // wrap in Arc to avoid cloning the entire schema for Parquet, CSV, and inner loops in CSV path
            let arced_schema = column_schema.map(Arc::new);

            // if-if instead of if-else to support directories with mixed parquet and CSV files
            if is_parquet {
                load_nodes_from_parquet(
                    &self.graph,
                    path.as_path(),
                    time,
                    event_id,
                    id,
                    node_type,
                    node_type_col,
                    &properties,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    layer_col,
                    None,
                    batch_size,
                    true,
                    arced_schema.clone(),
                )?;
            }
            if is_csv {
                load_nodes_from_csv_path(
                    &self.graph,
                    &path,
                    time,
                    id,
                    node_type,
                    node_type_col,
                    &properties,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    layer_col,
                    csv_options.as_ref(),
                    arced_schema,
                    event_id,
                )?;
            }
            if !is_parquet && !is_csv {
                return Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' contains invalid path. Paths must either point to a Parquet/CSV file, or a directory containing Parquet/CSV files")));
            }
            Ok(())
        } else {
            Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' invalid. Valid data sources are: a single Parquet or CSV file, a directory containing Parquet or CSV files, and objects that implement an __arrow_c_stream__ method.")))
        }
    }

    /// Load edges into the graph from any data source that supports the ArrowStreamExportable protocol (by providing an __arrow_c_stream__() method),
    /// a path to a CSV or Parquet file, or a directory containing multiple CSV or Parquet files.
    /// The following are known to support the ArrowStreamExportable protocol: Pandas dataframes, FireDucks(.pandas) dataframes,
    /// Polars dataframes, Arrow tables, DuckDB (e.g. DuckDBPyRelation obtained from running an SQL query).
    ///
    /// Arguments:
    ///     data (Any): The data source containing the edges.
    ///     time (str): The column name for the update timestamps.
    ///     src (str): The column name for the source node IDs.
    ///     dst (str): The column name for the destination node IDs.
    ///     properties (List[str], optional): List of edge property column names. Defaults to None.
    ///     metadata (List[str], optional): List of edge metadata column names. Defaults to None.
    ///     shared_metadata (PropInput, optional): A dictionary of metadata properties that will be added to every edge. Defaults to None.
    ///     layer (str, optional): A value to use as the layer for all edges. Cannot be used in combination with layer_col. Defaults to None.
    ///     layer_col (str, optional): The edge layer column name in a dataframe. Cannot be used in combination with layer. Defaults to None.
    ///     schema (list[tuple[str, DataType | PropType | str]] | dict[str, DataType | PropType | str], optional): A list of (column_name, column_type) tuples or dict of {"column_name": column_type} to cast columns to. Defaults to None.
    ///     csv_options (dict[str, str | bool], optional): A dictionary of CSV reading options such as delimiter, comment, escape, quote, and terminator characters, as well as allow_truncated_rows and has_header flags. Defaults to None.
    ///     event_id (str, optional): The column name for the secondary index. Defaults to None.
    ///     batch_size (int, optional): Read parquet rows <batch_size> at a time. Only for parquet, ignored for other inputs
    ///
    /// Returns:
    ///     None: This function does not return a value if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(
        signature = (data, time, src, dst, properties = None, metadata = None, shared_metadata = None, layer = None, layer_col = None, schema = None, csv_options = None, event_id = None, batch_size = None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn load_edges(
        &self,
        data: &Bound<PyAny>,
        time: &str,
        src: &str,
        dst: &str,
        properties: Option<Vec<PyBackedStr>>,
        metadata: Option<Vec<PyBackedStr>>,
        shared_metadata: Option<HashMap<String, Prop>>,
        layer: Option<&str>,
        layer_col: Option<&str>,
        schema: Option<Bound<PyAny>>,
        csv_options: Option<CsvReadOptions>,
        event_id: Option<&str>,
        batch_size: Option<usize>,
    ) -> Result<(), GraphError> {
        let properties = convert_py_prop_args(properties.as_deref()).unwrap_or_default();
        let metadata = convert_py_prop_args(metadata.as_deref()).unwrap_or_default();
        let column_schema = convert_py_schema(schema)?;
        if data.hasattr("__arrow_c_stream__")? {
            load_edges_from_arrow_c_stream(
                &self.graph,
                data,
                time,
                src,
                dst,
                &properties,
                &metadata,
                shared_metadata.as_ref(),
                layer,
                layer_col,
                column_schema,
                event_id,
            )
        } else if let Ok(path) = data.extract::<PathBuf>() {
            // extracting PathBuf handles Strings too
            let is_parquet = is_parquet_path(&path)?;
            let is_csv = is_csv_path(&path)?;

            // fail before loading anything at all to avoid loading partial data
            if !is_csv && csv_options.is_some() {
                return Err(GraphError::from(PyValueError::new_err(format!(
                    "CSV options were passed but no CSV files were detected at {}.",
                    path.display()
                ))));
            }

            // wrap in Arc to avoid cloning the entire schema for Parquet, CSV, and inner loops in CSV path
            let arced_schema = column_schema.map(Arc::new);

            // if-if instead of if-else to support directories with mixed parquet and CSV files
            if is_parquet {
                load_edges_from_parquet(
                    &self.graph,
                    &path,
                    ColumnNames::new(time, event_id, src, dst, layer_col),
                    true,
                    &properties,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    batch_size,
                    arced_schema.clone(),
                )?;
            }
            if is_csv {
                load_edges_from_csv_path(
                    &self.graph,
                    &path,
                    time,
                    src,
                    dst,
                    &properties,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    layer_col,
                    csv_options.as_ref(),
                    arced_schema.clone(),
                    event_id,
                )?;
            }
            if !is_parquet && !is_csv {
                return Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' contains invalid path. Paths must either point to a Parquet/CSV file, or a directory containing Parquet/CSV files")));
            }
            Ok(())
        } else {
            Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' invalid. Valid data sources are: a single Parquet or CSV file, a directory containing Parquet or CSV files, and objects that implement an __arrow_c_stream__ method.")))
        }
    }

    /// Load node metadata into the graph from any data source that supports the ArrowStreamExportable protocol (by providing an __arrow_c_stream__() method),
    /// a path to a CSV or Parquet file, or a directory containing multiple CSV or Parquet files.
    /// The following are known to support the ArrowStreamExportable protocol: Pandas dataframes, FireDucks(.pandas) dataframes,
    /// Polars dataframes, Arrow tables, DuckDB (e.g. DuckDBPyRelation obtained from running an SQL query).
    ///
    /// Arguments:
    ///     data (Any): The data source containing node information.
    ///     id(str): The column name for the node IDs.
    ///     node_type (str, optional): A value to use as the node type for all nodes. Cannot be used in combination with node_type_col. Defaults to None.
    ///     node_type_col (str, optional): The node type column name in a dataframe. Cannot be used in combination with node_type. Defaults to None.
    ///     metadata (List[str], optional): List of node metadata column names. Defaults to None.
    ///     shared_metadata (PropInput, optional): A dictionary of metadata properties that will be added to every node. Defaults to None.
    ///     schema (list[tuple[str, DataType | PropType | str]] | dict[str, DataType | PropType | str], optional): A list of (column_name, column_type) tuples or dict of {"column_name": column_type} to cast columns to. Defaults to None.
    ///     csv_options (dict[str, str | bool], optional): A dictionary of CSV reading options such as delimiter, comment, escape, quote, and terminator characters, as well as allow_truncated_rows and has_header flags. Defaults to None.
    ///     batch_size (int, optional): Read parquet rows <batch_size> at a time. Only for parquet, ignored for other inputs
    ///
    /// Returns:
    ///     None: This function does not return a value if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(
        signature = (data, id, node_type = None, node_type_col = None, metadata = None, shared_metadata = None, schema = None, csv_options = None, batch_size = None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn load_node_metadata(
        &self,
        data: &Bound<PyAny>,
        id: &str,
        node_type: Option<&str>,
        node_type_col: Option<&str>,
        metadata: Option<Vec<PyBackedStr>>,
        shared_metadata: Option<HashMap<String, Prop>>,
        schema: Option<Bound<PyAny>>,
        csv_options: Option<CsvReadOptions>,
        batch_size: Option<usize>,
    ) -> Result<(), GraphError> {
        let metadata = convert_py_prop_args(metadata.as_deref()).unwrap_or_default();
        let column_schema = convert_py_schema(schema)?;
        if data.hasattr("__arrow_c_stream__")? {
            load_node_metadata_from_arrow_c_stream(
                &self.graph,
                data,
                id,
                node_type,
                node_type_col,
                &metadata,
                shared_metadata.as_ref(),
                column_schema,
            )
        } else if let Ok(path) = data.extract::<PathBuf>() {
            // extracting PathBuf handles Strings too
            let is_parquet = is_parquet_path(&path)?;
            let is_csv = is_csv_path(&path)?;

            // fail before loading anything at all to avoid loading partial data
            if !is_csv && csv_options.is_some() {
                return Err(GraphError::from(PyValueError::new_err(format!(
                    "CSV options were passed but no CSV files were detected at {}.",
                    path.display()
                ))));
            }

            // wrap in Arc to avoid cloning the entire schema for Parquet, CSV, and inner loops in CSV path
            let arced_schema = column_schema.map(Arc::new);

            // if-if instead of if-else to support directories with mixed parquet and CSV files
            if is_parquet {
                load_node_metadata_from_parquet(
                    &self.graph,
                    path.as_path(),
                    id,
                    node_type,
                    node_type_col,
                    None,
                    None,
                    &metadata,
                    shared_metadata.as_ref(),
                    None,
                    None,
                    batch_size,
                    arced_schema.clone(),
                    false,
                )?;
            }
            if is_csv {
                load_node_metadata_from_csv_path(
                    &self.graph,
                    &path,
                    id,
                    node_type,
                    node_type_col,
                    &metadata,
                    shared_metadata.as_ref(),
                    csv_options.as_ref(),
                    arced_schema,
                )?;
            }
            if !is_parquet && !is_csv {
                return Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' contains invalid path. Paths must either point to a Parquet/CSV file, or a directory containing Parquet/CSV files")));
            }
            Ok(())
        } else {
            Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' invalid. Valid data sources are: a single Parquet or CSV file, a directory containing Parquet or CSV files, and objects that implement an __arrow_c_stream__ method.")))
        }
    }

    /// Load edge metadata into the graph from any data source that supports the ArrowStreamExportable protocol (by providing an __arrow_c_stream__() method),
    /// a path to a CSV or Parquet file, or a directory containing multiple CSV or Parquet files.
    /// The following are known to support the ArrowStreamExportable protocol: Pandas dataframes, FireDucks(.pandas) dataframes,
    /// Polars dataframes, Arrow tables, DuckDB (e.g. DuckDBPyRelation obtained from running an SQL query).
    ///
    /// Arguments:
    ///     data (Any): The data source containing edge information.
    ///     src (str): The column name for the source node.
    ///     dst (str): The column name for the destination node.
    ///     metadata (List[str], optional): List of edge metadata column names. Defaults to None.
    ///     shared_metadata (PropInput, optional): A dictionary of metadata properties that will be added to every edge. Defaults to None.
    ///     layer (str, optional): The edge layer name. Defaults to None.
    ///     layer_col (str, optional): The edge layer column name in a dataframe. Defaults to None.
    ///     schema (list[tuple[str, DataType | PropType | str]] | dict[str, DataType | PropType | str], optional): A list of (column_name, column_type) tuples or dict of {"column_name": column_type} to cast columns to. Defaults to None.
    ///     csv_options (dict[str, str | bool], optional): A dictionary of CSV reading options such as delimiter, comment, escape, quote, and terminator characters, as well as allow_truncated_rows and has_header flags. Defaults to None.
    ///     batch_size (int, optional): Read parquet rows <batch_size> at a time. Only for parquet, ignored for other inputs
    ///
    /// Returns:
    ///     None: This function does not return a value if the operation is successful.
    ///
    /// Raises:
    ///     GraphError: If the operation fails.
    #[pyo3(
        signature = (data, src, dst, metadata = None, shared_metadata = None, layer = None, layer_col = None, schema = None, csv_options = None, batch_size = None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn load_edge_metadata(
        &self,
        data: &Bound<PyAny>,
        src: &str,
        dst: &str,
        metadata: Option<Vec<PyBackedStr>>,
        shared_metadata: Option<HashMap<String, Prop>>,
        layer: Option<&str>,
        layer_col: Option<&str>,
        schema: Option<Bound<PyAny>>,
        csv_options: Option<CsvReadOptions>,
        batch_size: Option<usize>,
    ) -> Result<(), GraphError> {
        let metadata = convert_py_prop_args(metadata.as_deref()).unwrap_or_default();
        let column_schema = convert_py_schema(schema)?;
        if data.hasattr("__arrow_c_stream__")? {
            load_edge_metadata_from_arrow_c_stream(
                &self.graph,
                data,
                src,
                dst,
                &metadata,
                shared_metadata.as_ref(),
                layer,
                layer_col,
                column_schema,
            )
        } else if let Ok(path) = data.extract::<PathBuf>() {
            // extracting PathBuf handles Strings too
            let is_parquet = is_parquet_path(&path)?;
            let is_csv = is_csv_path(&path)?;

            // fail before loading anything at all to avoid loading partial data
            if !is_csv && csv_options.is_some() {
                return Err(GraphError::from(PyValueError::new_err(format!(
                    "CSV options were passed but no CSV files were detected at {}.",
                    path.display()
                ))));
            }

            // wrap in Arc to avoid cloning the entire schema for Parquet, CSV, and inner loops in CSV path
            let arced_schema = column_schema.map(Arc::new);

            // if-if instead of if-else to support directories with mixed parquet and CSV files
            if is_parquet {
                load_edge_metadata_from_parquet(
                    &self.graph,
                    path.as_path(),
                    src,
                    dst,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    layer_col,
                    batch_size,
                    arced_schema.clone(),
                    true,
                )?;
            }
            if is_csv {
                load_edge_metadata_from_csv_path(
                    &self.graph,
                    &path,
                    src,
                    dst,
                    &metadata,
                    shared_metadata.as_ref(),
                    layer,
                    layer_col,
                    csv_options.as_ref(),
                    arced_schema,
                )?;
            }
            if !is_parquet && !is_csv {
                return Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' contains invalid path. Paths must either point to a Parquet/CSV file, or a directory containing Parquet/CSV files")));
            }
            Ok(())
        } else {
            Err(GraphError::PythonError(PyValueError::new_err("Argument 'data' invalid. Valid data sources are: a single Parquet or CSV file, a directory containing Parquet or CSV files, and objects that implement an __arrow_c_stream__ method.")))
        }
    }
}
