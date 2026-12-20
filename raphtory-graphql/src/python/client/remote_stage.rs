use crate::client::{EdgeLoad, NodeLoad, RemoteStage};
use pyo3::prelude::*;
use raphtory::python::utils::execute_async_task;

/// A new version of a graph on the server, built from parquet files there. Loads are sent
/// together, in the order they were added, by `finish`.
#[pyclass(name = "RemoteStage", module = "raphtory.graphql")]
pub struct PyRemoteStage {
    pub(crate) stage: RemoteStage,
}

#[pymethods]
impl PyRemoteStage {
    /// Add nodes from parquet data on the server to the stage.
    ///
    /// Arguments:
    ///     data_path (str): a parquet file or directory on the server, under its `parquet.allowed_paths`.
    ///     time (str): the column name for the timestamps.
    ///     id (str): the column name for the node IDs.
    ///     node_type (str, optional): a node type for all nodes. Cannot be combined with `node_type_col`.
    ///     node_type_col (str, optional): the node type column name. Cannot be combined with `node_type`.
    ///     properties (list[str], optional): node property column names.
    ///     metadata (list[str], optional): node metadata column names.
    ///     schema (str, optional): a JSON object of `{"column_name": column_type}` to cast columns to.
    ///     event_id (str, optional): the column name for the secondary index.
    ///     layer (str, optional): a layer for all nodes. Cannot be combined with `layer_col`.
    ///     layer_col (str, optional): the node layer column name. Cannot be combined with `layer`.
    ///
    /// Returns:
    ///     None:
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (data_path, time, id, node_type=None, node_type_col=None, properties=None, metadata=None, schema=None, event_id=None, layer=None, layer_col=None))]
    fn load_nodes(
        &mut self,
        data_path: String,
        time: String,
        id: String,
        node_type: Option<String>,
        node_type_col: Option<String>,
        properties: Option<Vec<String>>,
        metadata: Option<Vec<String>>,
        schema: Option<String>,
        event_id: Option<String>,
        layer: Option<String>,
        layer_col: Option<String>,
    ) {
        self.stage.load_nodes(NodeLoad {
            data_path,
            time,
            id,
            node_type,
            node_type_col,
            properties,
            metadata,
            schema,
            event_id,
            layer,
            layer_col,
        });
    }

    /// Add edges from parquet data on the server to the stage.
    ///
    /// Arguments:
    ///     data_path (str): a parquet file or directory on the server, under its `parquet.allowed_paths`.
    ///     time (str): the column name for the update timestamps.
    ///     src (str): the column name for the source node IDs.
    ///     dst (str): the column name for the destination node IDs.
    ///     properties (list[str], optional): edge property column names.
    ///     metadata (list[str], optional): edge metadata column names.
    ///     schema (str, optional): a JSON object of `{"column_name": column_type}` to cast columns to.
    ///     event_id (str, optional): the column name for the secondary index.
    ///     layer (str, optional): a layer for all edges. Cannot be combined with `layer_col`.
    ///     layer_col (str, optional): the edge layer column name. Cannot be combined with `layer`.
    ///
    /// Returns:
    ///     None:
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (data_path, time, src, dst, properties=None, metadata=None, schema=None, event_id=None, layer=None, layer_col=None))]
    fn load_edges(
        &mut self,
        data_path: String,
        time: String,
        src: String,
        dst: String,
        properties: Option<Vec<String>>,
        metadata: Option<Vec<String>>,
        schema: Option<String>,
        event_id: Option<String>,
        layer: Option<String>,
        layer_col: Option<String>,
    ) {
        self.stage.load_edges(EdgeLoad {
            data_path,
            time,
            src,
            dst,
            properties,
            metadata,
            schema,
            event_id,
            layer,
            layer_col,
        });
    }

    /// Build the version from every load and, if the stage was started with `set_active`, make
    /// it the active one. Nothing is applied when a load fails.
    ///
    /// Returns once the version is committed, which can take as long as the server needs to
    /// make it durable.
    ///
    /// Returns:
    ///     int: the number of the new version.
    ///
    /// Raises:
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if a load fails, or the server will not commit the version.
    fn finish(&self) -> PyResult<u32> {
        let stage = self.stage.clone();
        let finished = execute_async_task(move || async move { stage.finish().await });
        finished.map_err(PyErr::from)
    }
}
