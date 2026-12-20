use crate::{
    client::{
        is_online,
        remote_client::{GraphSource, RemoteClient},
        ClientError,
    },
    model::graph::GqlGraphType,
    python::{
        client::{remote_graph::PyRemoteGraph, remote_stage::PyRemoteStage},
        translate_from_python, translate_map_to_python,
    },
};
use pyo3::{
    exceptions::{PyException, PyValueError},
    prelude::*,
    types::PyDict,
};
use raphtory::{db::api::view::MaterializedGraph, python::utils::execute_async_task};
use serde_json::Value as JsonValue;
use std::{collections::HashMap, future::Future, path::PathBuf, str::FromStr, sync::Arc};
use url::Url;

/// What `upload_graph` takes: a loaded graph, or the path of one saved on the client.
#[derive(FromPyObject)]
pub enum PyGraphSource {
    Loaded(MaterializedGraph),
    Saved(PathBuf),
}

/// A client for handling GraphQL operations in the context of Raphtory.
///
/// Arguments:
///     url (str): the URL of the Raphtory GraphQL server
///     token (str, optional): a bearer token sent with every request; omit for
///         an unauthenticated server. The token writes only with the claim
///         `"access": "rw"`; `"ro"` or no `access` claim is read-only. Values are
///         lowercase; any other value is treated as no token.
#[derive(Clone)]
#[pyclass(name = "RaphtoryClient", module = "raphtory.graphql", from_py_object)]
pub struct PyRaphtoryClient {
    pub(crate) client: RemoteClient,
}

impl PyRaphtoryClient {
    /// The underlying client, for callers building on top of it.
    pub fn remote_client(&self) -> &RemoteClient {
        &self.client
    }
}

impl PyRaphtoryClient {
    /// Run an async operation that returns Result<O, ClientError> and map errors to PyErr.
    pub(crate) fn run_async<F, Fut, O>(&self, f: F) -> PyResult<O>
    where
        F: FnOnce(RemoteClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<O, ClientError>> + Send + 'static,
        O: Send + 'static,
    {
        let client = self.client.clone();
        let fut = f(client);
        let result = execute_async_task(|| fut);
        result.map_err(PyErr::from)
    }

    pub(crate) fn query_with_json_variables(
        &self,
        query: String,
        variables: serde_json::Map<String, JsonValue>,
    ) -> PyResult<HashMap<String, JsonValue>> {
        self.run_async(move |client| async move {
            client.query(&query, JsonValue::Object(variables)).await
        })
    }
}

#[pymethods]
impl PyRaphtoryClient {
    #[new]
    #[pyo3(signature = (url, token=None))]
    pub(crate) fn new(url: String, token: Option<String>) -> PyResult<Self> {
        let url = Url::parse(url.as_str()).map_err(|e| PyException::new_err(e.to_string()))?;
        let client =
            execute_async_task(|| RemoteClient::connect(url, token)).map_err(PyErr::from)?;
        Ok(Self { client })
    }

    /// Return a new client identical to this one but authenticating with a
    /// different bearer token.
    ///
    /// Purely client-side: no server round-trip is made. Useful for acting as a
    /// different principal (for example, an admin dropping to a reader token)
    /// without reconstructing the client.
    ///
    /// Arguments:
    ///     token (str): the bearer token the returned client should send.
    ///
    /// Returns:
    ///     RaphtoryClient: a new client using the given token.
    fn with_token(&self, token: String) -> Self {
        Self {
            client: self.client.with_token(token),
        }
    }

    /// Return a new client identical to this one but sending `key` as the
    /// caller's embedding API key with every query.
    ///
    /// The server uses it, instead of its own key, for the embedding calls the
    /// query makes: similarity searches, vectorising, and re-embedding updated
    /// entities. Purely client-side: no server round-trip is made, so a
    /// short-lived key can be swapped for a fresh one by calling this again.
    ///
    /// Arguments:
    ///     key (str): the embedding API key the returned client should send.
    ///
    /// Returns:
    ///     RaphtoryClient: a new client sending the given key.
    fn with_embedding_api_key(&self, key: String) -> Self {
        Self {
            client: self.client.with_embedding_api_key(key),
        }
    }

    /// Check if the server is online.
    ///
    /// Returns:
    ///     bool: Returns true if server is online otherwise false.
    fn is_server_online(&self) -> bool {
        is_online(self.client.url.as_ref())
    }

    /// Make a GraphQL query against the server.
    /// The client remembers the version of each graph it is served and asks later reads for at least that version (minVersion).
    ///
    /// Arguments:
    ///     query (str): the query to make.
    ///     variables (dict[str, Any], optional): a dict of variables present on the query and their values.
    ///
    /// Returns:
    ///     dict[str, Any]: The data field from the graphQL response.
    #[pyo3(signature = (query, variables = None))]
    pub(crate) fn query<'py>(
        &self,
        py: Python<'py>,
        query: String,
        variables: Option<HashMap<String, Bound<'py, PyAny>>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let variables = variables.unwrap_or_default();
        let mut json_variables = serde_json::Map::new();
        for (key, value) in variables {
            let json_value = translate_from_python(value)?;
            json_variables.insert(key, json_value);
        }
        let data = py.detach(|| self.query_with_json_variables(query, json_variables))?;
        translate_map_to_python(py, data)
    }

    /// Upload a graph to the server, either a loaded graph or one saved on the client.
    ///
    /// The graph is streamed from disk, so it does not have to fit in memory. A loaded disk
    /// graph is sent as its own storage files, which the server opens without re-ingesting.
    ///
    /// Arguments:
    ///     path (str): the path of the graph on the server
    ///     graph (Graph | PersistentGraph | str | PathLike): the graph to upload, or the path
    ///         of a saved graph (a folder or a zip) on the client
    ///     overwrite (bool): overwrite existing graph. Defaults to False.
    ///
    /// Returns:
    ///     None:
    #[pyo3(signature = (path, graph, overwrite = false))]
    fn upload_graph(&self, path: String, graph: PyGraphSource, overwrite: bool) -> PyResult<()> {
        self.run_async(move |client| async move {
            let graph = match &graph {
                PyGraphSource::Loaded(graph) => GraphSource::Graph(graph),
                PyGraphSource::Saved(saved) => GraphSource::Path(saved),
            };
            client.upload_graph(&path, graph, overwrite).await
        })
    }

    /// Copy the graph at `path` on the server to `new_path` on the server.
    ///
    /// Paths are relative to the server's working directory and may be nested, e.g. `team/g`.
    ///
    /// Arguments:
    ///     path (str): the path of the graph to be copied
    ///     new_path (str): the new path of the copied graph
    ///     overwrite (bool): replace a graph already at `new_path`. Defaults to False.
    ///
    /// Returns:
    ///     None:
    ///
    /// Raises:
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if the graph does not exist, `new_path` already exists and `overwrite` is
    ///         False, or a path is invalid.
    #[pyo3(signature = (path, new_path, overwrite = false))]
    fn copy_graph(&self, path: String, new_path: String, overwrite: bool) -> PyResult<()> {
        self.run_async(
            move |client| async move { client.copy_graph(&path, &new_path, overwrite).await },
        )
    }

    /// Move the graph at `path` on the server to `new_path` on the server.
    ///
    /// Paths are relative to the server's working directory and may be nested, e.g. `team/g`.
    ///
    /// Arguments:
    ///     path (str): the path of the graph to be moved
    ///     new_path (str): the new path of the moved graph
    ///     overwrite (bool): replace a graph already at `new_path`. Defaults to False.
    ///
    /// Returns:
    ///     None:
    ///
    /// Raises:
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if the graph does not exist, `new_path` already exists and `overwrite` is
    ///         False, or a path is invalid.
    #[pyo3(signature = (path, new_path, overwrite = false))]
    fn move_graph(&self, path: String, new_path: String, overwrite: bool) -> PyResult<()> {
        self.run_async(
            move |client| async move { client.move_graph(&path, &new_path, overwrite).await },
        )
    }

    /// Delete the graph at `path` on the server.
    ///
    /// Paths are relative to the server's working directory and may be nested, e.g. `team/g`.
    ///
    /// Arguments:
    ///     path (str): the path of the graph to be deleted
    ///
    /// Returns:
    ///     None:
    ///
    /// Raises:
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if the graph does not exist or the path is invalid.
    #[pyo3(signature = (path))]
    fn delete_graph(&self, path: String) -> PyResult<()> {
        self.run_async(move |client| async move { client.delete_graph(&path).await })
    }

    /// Receive the graph at `path` on the server.
    ///
    /// Paths are relative to the server's working directory and may be nested, e.g. `team/g`.
    ///
    /// Note:
    /// This downloads a copy of the graph. Modifications are not persisted to the server.
    ///
    /// Arguments:
    ///     path (str): the path of the graph to be received
    ///
    /// Returns:
    ///     Union[Graph, PersistentGraph]: A copy of the graph
    ///
    /// Raises:
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if the graph does not exist or the path is invalid.
    fn receive_graph(&self, path: String) -> PyResult<MaterializedGraph> {
        self.run_async(move |client| async move { client.receive_graph_decoded(&path).await })
    }

    /// Create a new empty Graph on the server at path.
    ///
    /// Paths are relative to the server's working directory and may be nested, e.g. `team/g`.
    ///
    /// Arguments:
    ///     path (str): the path of the graph to be created
    ///     graph_type (Literal["EVENT", "PERSISTENT"]): the type of graph that should be created - this can be EVENT or PERSISTENT
    ///
    /// Returns:
    ///     RemoteGraph: a reference to the newly created graph.
    ///
    /// Raises:
    ///     ValueError: if `graph_type` is not EVENT or PERSISTENT.
    ///     RemotePermissionError: if the token lacks permission.
    ///     Exception: if `path` already exists or is invalid.
    fn new_graph(&self, path: String, graph_type: String) -> PyResult<PyRemoteGraph> {
        // The Python surface keeps the string spelling; parsing it here is the
        // boundary where it becomes a typed graph model, so an invalid value
        // fails with a clear message before any request is sent.
        let graph_type = GqlGraphType::from_str(&graph_type).map_err(PyValueError::new_err)?;
        let create_path = path.clone();
        self.run_async(
            move |client| async move { client.new_graph(&create_path, graph_type).await },
        )?;
        Ok(self.remote_graph(path))
    }

    /// Get a RemoteGraph reference to a graph on the server at path
    ///
    /// Arguments:
    ///     path (str): the path of the graph
    ///
    /// Returns:
    ///     RemoteGraph: the remote graph reference
    ///
    fn remote_graph(&self, path: String) -> PyRemoteGraph {
        PyRemoteGraph {
            graph: Arc::new(self.client.remote_graph(path)),
        }
    }

    /// Start a stage of the graph at `path`: loads added to it build a new version on the
    /// server, and its `finish` returns once that version is committed. Nothing is sent
    /// before `finish`.
    ///
    /// Arguments:
    ///     path (str): the path of the graph, which must be stored on disk.
    ///     set_active (bool): make the new version the active one. Defaults to True.
    ///
    /// Returns:
    ///     RemoteStage: the stage to add loads to.
    #[pyo3(signature = (path, set_active = true))]
    fn stage(&self, path: String, set_active: bool) -> PyRemoteStage {
        PyRemoteStage {
            stage: self.client.stage(path, set_active),
        }
    }
}
