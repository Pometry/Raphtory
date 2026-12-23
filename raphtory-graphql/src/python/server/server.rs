use crate::{
    config::app_config::AppConfigBuilder,
    python::server::{
        running_server::PyRunningGraphServer, wait_server, BridgeCommand, ServerStarted,
    },
    server::ServerError,
    GraphServer,
};
use crossbeam_channel::RecvTimeoutError;
use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyDict};
use pythonize::{depythonize, pythonize};
use raphtory::{
    db::api::storage::storage::Args,
    python::utils::{block_on, get_runtime},
};
use raphtory_api::python::error::adapt_err_value;
use std::{path::PathBuf, thread, time::Duration};

#[cfg(feature = "vectors")]
use {
    pyo3::exceptions::PyAttributeError,
    raphtory_vectors::{
        python::{PyOpenAIEmbeddings, TemplateConfig},
        template::{DocumentTemplate, DEFAULT_EDGE_TEMPLATE, DEFAULT_NODE_TEMPLATE},
    },
};

/// A class for defining and running a Raphtory GraphQL server
///
/// Arguments:
///     work_dir (str | PathLike): the working directory for the server
///     config_path (str | PathLike, optional): path to a TOML config file, loaded first
///     config (dict, optional): configuration overrides applied on top of `config_path`, as a
///                              dict of nested sections. Unknown section or field names raise an
///                              error. The available sections and fields are:
///
///                              * `logging`: `log_level` (str)
///                              * `cache`: `capacity` (int) - maximum number of graphs to keep
///                                in memory at once, `read_only` (bool, serve every graph
///                                read-only; mutations fail), `read_only_graphs` (list[str],
///                                paths relative to the work dir of the only graphs served
///                                read-only; supersedes `read_only`)
///                              * `tracing`: `enabled` (bool), `level` (str, one of "COMPLETE",
///                                "ESSENTIAL", "MINIMAL", case-insensitive), `agent_host` (str),
///                                `service_name` (str), `transport_protocol` (str),
///                                `transport_headers` (dict[str, str]),
///                                `transport_certificate` (str | PathLike)
///                              * `auth`: `public_key` (str, base64-encoded key used to verify
///                                bearer tokens), `require_auth_for_reads` (bool),
///                                `audience` (str), `issuer` (str), `role_claim` (str).
///                                A token gets write access only with the claim
///                                `"access": "rw"`; `"ro"` or no `access` claim is read-only.
///                                Values are lowercase; any other value fails validation and
///                                the request is treated as having no token
///                              * `concurrency`: `heavy_query_limit` (int, maximum number of
///                                expensive traversal queries allowed to run simultaneously;
///                                extra queries are parked on a semaphore; also bounds SPARQL
///                                queries and SHACL validations),
///                                `exclusive_writes` (bool, run write operations one at a time
///                                and block reads until complete), `disable_batching` (bool,
///                                reject batched GraphQL requests), `max_batch_size` (int, cap
///                                on the number of queries in a batched request; null for
///                                unlimited), `disable_lists` (bool, disable bulk `list`
///                                endpoints so clients must use `page`), `max_page_size` (int),
///                                `max_sparql_query_length` (int, maximum length in bytes of a
///                                SPARQL query; default 16384, null for unlimited),
///                                `max_sparql_triple_patterns` (int, maximum number of triple
///                                patterns of a SPARQL query; default 100, null for unlimited),
///                                `max_sparql_result_bytes` (int, maximum size in bytes of the
///                                results of a SPARQL query; default 268435456, null for
///                                unlimited), `max_sparql_query_ms` (int, maximum time in
///                                milliseconds a SPARQL query may run, checked while it is
///                                evaluated, not parsed or planned; default 30000, null for
///                                unlimited), `max_shacl_shapes_length` (int, maximum length in
///                                bytes of the shapes of `validateShacl`; default 102400, null
///                                for unlimited), `max_shacl_results` (int, maximum number of
///                                results of a SHACL validation, split evenly across the shapes
///                                with targets; default 10000, null for unlimited),
///                                `max_shacl_validation_ms` (int, maximum time in milliseconds a
///                                SHACL validation may run; default 30000, null for unlimited),
///                                `max_concurrent_loads` (int, maximum graph loads decoding at
///                                once; null for cores / 4, at least 2), `caching_threads` (int,
///                                threads caching filtered graph views; null for 4 with more
///                                than 6 cores, otherwise cores / 2), `max_concurrent_compute`
///                                (int, maximum compute jobs at once, at least 1; null for 8
///                                times the compute threads), `compute_stack_size` (int, stack
///                                size in bytes of each compute thread; null for 256KB per
///                                concurrent compute job, at least 64MB)
///                              * `schema`: `max_query_depth` (int), `max_query_complexity`
///                                (int, based on the number of fields selected),
///                                `max_recursive_depth` (int, safety limit against stack
///                                overflows from pathologically structured queries),
///                                `max_directives_per_field` (int),
///                                `disable_introspection` (bool),
///                                `disable_ui` (bool, do not serve the browser UI),
///                                `disable_rdf` (bool, leave `rdfGraph` out of the schema; also
///                                turns off the SPARQL endpoint and SHACL),
///                                `disable_sparql_endpoint` (bool, do not serve `/sparql`),
///                                `disable_shacl` (bool, leave `validateShacl` out of the schema)
///                              * `parquet`: `allowed_paths` (list[str | PathLike]) - the paths
///                                parquet loading is restricted to
///                              * `rdf`: `chunk_rows` (int, triples per chunk an RDF document
///                                is loaded in; default 65536)
///                              * `public_dir` (str | PathLike): directory served as static
///                                files
///                              * `base_path` (str): the path prefix the server is reached
///                                under behind a reverse proxy, e.g. `/proxy/1736`; the UI
///                                then builds its routes and requests under it
///                              * `plugin_order` (list[str]): server extensions to apply
///                                first, in order; one can use what those before it added.
///                                Default: empty
///
///                              A section naming none of the above is taken as a server
///                              extension's settings, so which further sections are accepted
///                              depends on which extensions the build has.
#[pyclass(name = "GraphServer", module = "raphtory.graphql")]
pub struct PyGraphServer(Option<GraphServer>);

impl<'py> IntoPyObject<'py> for GraphServer {
    type Target = PyGraphServer;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyGraphServer(Some(self)).into_pyobject(py)
    }
}

impl From<ServerError> for PyErr {
    fn from(value: ServerError) -> Self {
        adapt_err_value(&value)
    }
}

#[cfg(feature = "vectors")]
fn template_from_python(
    nodes: TemplateConfig,
    edges: TemplateConfig,
) -> PyResult<DocumentTemplate> {
    if nodes.is_disabled() && edges.is_disabled() {
        Err(PyAttributeError::new_err(
            "at least one of nodes and edges has to be set to True or some string",
        ))
    } else {
        Ok(DocumentTemplate {
            node_template: nodes.get_template_or(DEFAULT_NODE_TEMPLATE),
            edge_template: edges.get_template_or(DEFAULT_EDGE_TEMPLATE),
        })
    }
}

impl PyGraphServer {
    fn inner(&self) -> Result<&GraphServer, PyErr> {
        self.0
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("Server already started"))
    }

    fn take_inner(&mut self) -> Result<GraphServer, PyErr> {
        self.0
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Server already started"))
    }
}

#[pymethods]
impl PyGraphServer {
    #[new]
    #[pyo3(
        signature = (
            work_dir, config_path=None, config=None
        )
    )]
    fn py_new(
        py: Python<'_>,
        work_dir: PathBuf,
        config_path: Option<PathBuf>,
        config: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        let mut app_config_builder = AppConfigBuilder::new();
        if let Some(config_path) = config_path {
            app_config_builder
                .load_from_path(config_path)
                .map_err(|err| PyRuntimeError::new_err(format!("Invalid config file: {err}")))?;
        }
        if let Some(config) = config {
            app_config_builder.update_from_json(depythonize(config.as_any())?)?;
        }
        let app_config = Some(app_config_builder.build());
        // An extension may block during startup (a role source syncs before the server is ready);
        // release the GIL so it doesn't freeze the interpreter and an in-process dependency can
        // still respond. Extensions are applied inside the runtime the server later runs on.
        let server = py.detach(|| {
            let _runtime = get_runtime().enter();
            GraphServer::new(work_dir, app_config, Args::default())
        })?;
        Ok(PyGraphServer(Some(server)))
    }

    /// The full config schema as a nested dict: every field, including ones unset by default.
    ///
    /// Returns:
    ///     dict: the configuration schema.
    fn config_schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let server = self.inner()?;
        let value = server.config().config_schema_json()?;
        Ok(pythonize(py, &value)?)
    }

    /// Vectorise the graph name in the server working directory.
    ///
    /// Arguments:
    ///     name (str): the path of the graph to vectorise, relative to the server's working directory.
    ///     embeddings (OpenAIEmbeddings): the embeddings to use
    ///     nodes (bool | str): if nodes have to be embedded or not or the custom template to use if a str is provided. Defaults to True.
    ///     edges (bool | str): if edges have to be embedded or not or the custom template to use if a str is provided. Defaults to True.
    ///
    /// Returns:
    ///     None:
    #[cfg(feature = "vectors")]
    #[pyo3(
        signature = (name, embeddings, nodes = TemplateConfig::Bool(true), edges = TemplateConfig::Bool(true))
    )]
    fn vectorise_graph(
        &self,
        py: Python,
        name: &str,
        embeddings: PyOpenAIEmbeddings,
        nodes: TemplateConfig,
        edges: TemplateConfig,
    ) -> PyResult<()> {
        let template = template_from_python(nodes, edges)?;
        let server = self.inner()?;
        // allow threads just in case the embedding server is using the same python runtime
        py.detach(|| {
            block_on(async move {
                server
                    .vectorise_graph(name, &template, embeddings.into())
                    .await?;
                Ok(())
            })
        })
    }

    /// Vectorise all graphs in the server working directory.
    ///
    /// Arguments:
    ///     embeddings (OpenAIEmbeddings): the embeddings to use
    ///     nodes (bool | str): if nodes have to be embedded or not or the custom template to use if a str is provided. Defaults to True.
    ///     edges (bool | str): if edges have to be embedded or not or the custom template to use if a str is provided. Defaults to True.
    ///
    /// Returns:
    ///     None:
    #[cfg(feature = "vectors")]
    #[pyo3(
        signature = (embeddings, nodes = TemplateConfig::Bool(true), edges = TemplateConfig::Bool(true))
    )]
    fn vectorise_all_graphs(
        &self,
        py: Python,
        embeddings: PyOpenAIEmbeddings,
        nodes: TemplateConfig,
        edges: TemplateConfig,
    ) -> PyResult<()> {
        let template = template_from_python(nodes, edges)?;
        // allow threads just in case the embedding server is using the same python runtime
        let server = self.inner()?;
        py.detach(|| {
            block_on(async move {
                server
                    .vectorise_all_graphs(&template, embeddings.into())
                    .await?;
                Ok(())
            })
        })
    }

    /// Start the server and return a handle to it.
    ///
    /// Arguments:
    ///     port (int, optional): the port to use. If not specified, tries 1736 by default and if that is not available starts on an arbitrary port.
    ///                           If specified and the port is in use, the server will fail to start.
    ///     timeout_ms (int): wait for server to be online. Defaults to 5000.
    ///
    /// Returns:
    ///     RunningGraphServer: The running server
    ///
    /// Raises:
    ///     RuntimeError: if the server is not online within `timeout_ms`; a server that comes online later is stopped.
    ///     Exception: if the server fails to start, with the server's error.
    #[pyo3(
        signature = (port = None, timeout_ms = 5000)
    )]
    pub fn start(
        &mut self,
        py: Python,
        port: Option<u16>,
        timeout_ms: u64,
    ) -> PyResult<PyRunningGraphServer> {
        let (sender, receiver) = crossbeam_channel::bounded::<BridgeCommand>(1);
        let (start_sender, start_receiver) = crossbeam_channel::bounded::<ServerStarted>(0);
        let cloned_sender = sender.clone();
        let server = self.take_inner()?;

        let join_handle = thread::spawn(move || {
            block_on(async move {
                let running_server = match port {
                    None => server.start().await?,
                    Some(port) => server.start_with_port(port).await?,
                };
                if start_sender
                    .send(ServerStarted {
                        port: running_server.port(),
                    })
                    .is_err()
                {
                    // This happens if the other end of the channel doesn't exist
                    running_server.stop().await;
                    return Ok(());
                };

                let tokio_sender = running_server._get_sender().clone();
                tokio::task::spawn_blocking(move || {
                    match receiver.recv().expect("Failed to wait for cancellation") {
                        BridgeCommand::StopServer => tokio_sender
                            .blocking_send(())
                            .expect("Failed to send cancellation signal"),
                        BridgeCommand::StopListening => (),
                    }
                });
                let result = running_server.wait().await;
                _ = cloned_sender.send(BridgeCommand::StopListening);
                result
            })
        });

        // the GIL is released, as a start hook may wait on something served by this interpreter
        let started = py.detach(|| start_receiver.recv_timeout(Duration::from_millis(timeout_ms)));
        let port = match started {
            Ok(msg) => msg.port,
            Err(err) => {
                match err {
                    RecvTimeoutError::Timeout => {
                        return Err(PyRuntimeError::new_err(format!(
                            "Failed to start server in {timeout_ms} milliseconds"
                        )))
                    }
                    RecvTimeoutError::Disconnected => {
                        // failure in server start, extract the error
                        let result = join_handle.join().unwrap(); // propagate any panic
                        let err = match result {
                            Ok(_) => PyRuntimeError::new_err("Failed to start server"),
                            Err(err) => adapt_err_value(&err),
                        };
                        return Err(err);
                    }
                }
            }
        };

        let server = PyRunningGraphServer::new(join_handle, sender, port)?;
        Ok(server)
    }

    /// Run the server, blocking the calling thread until it stops (e.g. on Ctrl-C).
    ///
    /// Arguments:
    ///     port (int, optional): The port to use. If not specified, tries 1736 by default and if that is not available starts on an arbitrary port.
    ///                           If specified and the port is in use, the server will fail to start.
    ///     timeout_ms (int): Timeout for waiting for the server to start. Defaults to 180000.
    ///
    /// Returns:
    ///     None:
    ///
    /// Raises:
    ///     RuntimeError: if the server is not online within `timeout_ms`.
    ///     Exception: if the server fails to start or exits with an error.
    #[pyo3(
        signature = (port = None, timeout_ms = 180000)
    )]
    pub fn run(&mut self, py: Python, port: Option<u16>, timeout_ms: u64) -> PyResult<()> {
        let mut server = self.start(py, port, timeout_ms)?.server_handler;
        py.detach(|| wait_server(&mut server))
    }
}

#[cfg(test)]
mod start_tests;
