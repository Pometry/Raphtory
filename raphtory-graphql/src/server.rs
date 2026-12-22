use crate::{
    auth::{AuthenticatedGraphQL, KeyResolver, MutationAuth},
    auth_policy::AuthorizationPolicy,
    cli::ServerArgs,
    config::{
        app_config::{AppConfig, AppConfigBuilder},
        auth_config::PublicKeyError,
    },
    data::{Data, ReadOnlyGraphs},
    model::App,
    observability::open_telemetry::OpenTelemetry,
    plugin::schema::RegisterPlugin,
    rayon::{configure_pools, PoolSettings},
    routes::{health, ready, version, PublicFilesEndpoint},
    server::ServerError::SchemaError,
};
#[cfg(feature = "rdf")]
use crate::{
    model::graph::rdf_graph::RdfSchema,
    sparql::{endpoint::SparqlEndpoint, jobs::RdfJobs},
};
use async_graphql::{
    dynamic::{Schema, SchemaBuilder},
    extensions::ExtensionFactory,
};
use futures_util::{future::BoxFuture, FutureExt};
use opentelemetry::trace::TracerProvider;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::{
    logs::SdkLoggerProvider,
    trace::{SdkTracerProvider, Tracer},
};
use poem::{
    endpoint::{make_sync, BoxEndpoint},
    get,
    listener::{Acceptor, Listener, TcpListener},
    middleware::{Compression, Cors},
    web::CompressionLevel,
    Endpoint, EndpointExt, Route, Server,
};
#[cfg(feature = "rdf")]
use poem::{
    http::{header::VARY, StatusCode},
    middleware::SetHeader,
};
use raphtory::db::api::storage::storage::Args;
use raphtory_api::core::utils::logging::{
    add_global_log_layers, install_global_logger, GlobalLogger, LogLayer, SourceFilter,
};
use serde_json::json;
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    error::Error,
    fs::{create_dir_all, File, TryLockError},
    future::Future,
    io::ErrorKind,
    mem::take,
    ops::Deref,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::Duration,
};
use thiserror::Error;
use tokio::{
    io,
    io::Result as IoResult,
    signal,
    sync::{
        mpsc,
        mpsc::{Receiver, Sender},
        watch,
    },
    task::JoinHandle,
};
use tracing::{debug, error, info, warn, Level};
use tracing_subscriber::{
    fmt::{self, format::FmtSpan},
    layer::SubscriberExt,
    Layer, Registry,
};
use url::ParseError;

#[cfg(feature = "vectors")]
use {
    crate::{paths::ValidGraphPaths, GQLError},
    raphtory_vectors::{storage::OpenAIEmbeddings, template::DocumentTemplate},
};

use crate::plugin::server::PluginRegistrationError;
pub use config::ConfigError;
use poem::listener::TcpAcceptor;

pub const DEFAULT_PORT: u16 = 1736;

/// In the root of a working directory, locked while a server that can write to it is running.
const WORK_DIR_LOCK_FILE: &str = ".raphtory-server.lock";

/// Acquire the server's writer lock for an operation such as offline restore.
/// Keep the returned file open until all changes to the directory are durable.
/// The lock file must stay in place so all writers contend on the same inode.
pub fn lock_work_dir(path: &Path) -> Result<File, ServerError> {
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join(WORK_DIR_LOCK_FILE))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(ServerError::WorkDirInUse(path.to_path_buf())),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

/// How long a stopping server waits for the requests in flight. After it, their connections are
/// closed, so that a request that never completes cannot keep the server from stopping, and the
/// server reports that it timed out.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 30 });

#[derive(Error, Debug)]
pub enum ServerError {
    #[error(transparent)]
    ConfigError(#[from] ConfigError),
    #[error(transparent)]
    ReqwestError(#[from] reqwest::Error),
    #[error(transparent)]
    IoError(#[from] io::Error),
    #[error("Public key error: {0}")]
    PublicKeyError(#[from] PublicKeyError),
    #[error("Cache error: {0}")]
    CacheError(String),
    #[error("No client id provided")]
    MissingClientId,
    #[error("No client secret provided")]
    MissingClientSecret,
    #[error("No tenant id provided")]
    MissingTenantId,
    #[error("Parse error: {0}")]
    FailedToParseUrl(#[from] ParseError),
    #[error("Failed to fetch JWKS")]
    FailedToFetchJWKS,
    #[error("Failed to load schema: {0}")]
    SchemaError(String),
    #[error("Failed to create endpoints: {0}")]
    EndpointError(String),
    #[error(transparent)]
    CliPluginRegistrationError(#[from] PluginRegistrationError),
    #[error("The working directory {0} is already in use by another Raphtory server")]
    WorkDirInUse(PathBuf),
    #[error("The server's log layers cannot be added: this process already has a log subscriber that Raphtory did not install")]
    LogSubscriberNotRaphtorys,
}

impl ServerError {
    pub fn config_error(err: impl Error + Send + Sync + 'static) -> Self {
        Self::ConfigError(ConfigError::Foreign(Box::new(err)))
    }
}

impl From<ServerError> for io::Error {
    fn from(error: ServerError) -> Self {
        io::Error::other(error)
    }
}

type SchemaDataInjector = Arc<dyn Fn(SchemaBuilder) -> SchemaBuilder + Send + Sync>;

type StartHook = Box<
    dyn FnOnce(GraphServer) -> BoxFuture<'static, Result<GraphServer, ServerError>> + Send + Sync,
>;

type ReadyCheck = Arc<dyn Fn() -> Option<String> + Send + Sync>;

type GraphqlWrapper = Box<dyn FnOnce(BoxEndpoint<'static>) -> BoxEndpoint<'static> + Send + Sync>;

type SchemaExtension = Box<dyn FnOnce(SchemaBuilder) -> SchemaBuilder + Send + Sync>;

/// A struct for defining and running a Raphtory GraphQL server
pub struct GraphServer {
    data: Data,
    config: AppConfig,
    schema_data: Vec<SchemaDataInjector>,
    schema_data_by_type: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    key_resolver: Option<Arc<dyn KeyResolver>>,
    schema_plugins: Vec<Box<dyn RegisterPlugin>>,
    start_hooks: Vec<StartHook>,
    schema_extensions: Vec<SchemaExtension>,
    ready_checks: Vec<ReadyCheck>,
    graphql_wrappers: Vec<GraphqlWrapper>,
    routes: Vec<(String, BoxEndpoint<'static>)>,
    log_layers: Vec<LogLayer>,
    log_sources: Vec<(String, Level)>,
    stop: watch::Sender<()>,
}

impl GraphServer {
    /// Creates a new server and returns a corresponding GraphServer object.
    ///
    /// Returns:
    ///     IoResult:
    pub fn new(
        work_dir: PathBuf,
        app_config: Option<AppConfig>,
        graph_args: Args,
    ) -> Result<Self, ServerError> {
        if !work_dir.exists() {
            create_dir_all(&work_dir)?;
        }
        let config = app_config.unwrap_or_default();
        configure_pools(PoolSettings {
            max_concurrent_loads: config.concurrency.max_concurrent_loads,
            caching_threads: config.concurrency.caching_threads,
            max_concurrent_compute: config.concurrency.max_concurrent_compute,
            compute_stack_size: config.concurrency.compute_stack_size,
        });
        let extensions = config.extensions.clone();
        let data = Data::new(work_dir.as_path(), &config, graph_args);
        let server = Self {
            data,
            config,
            schema_data: Vec::new(),
            schema_data_by_type: HashMap::new(),
            key_resolver: None,
            schema_plugins: Vec::new(),
            start_hooks: Vec::new(),
            schema_extensions: Vec::new(),
            ready_checks: Vec::new(),
            graphql_wrappers: Vec::new(),
            routes: Vec::new(),
            log_layers: Vec::new(),
            log_sources: Vec::new(),
            stop: watch::channel(()).0,
        };
        #[cfg(feature = "rdf")]
        let server = if server.config.schema.disable_rdf {
            server
        } else {
            let shacl = !server.config.schema.disable_shacl;
            server.with_schema_plugin(RdfSchema { shacl })
        };
        extensions.process(server)
    }

    pub fn new_from_args(args: ServerArgs) -> Result<Self, ServerError> {
        let app_config = AppConfigBuilder::new_from_args(args.config_args)?.build();
        let work_dir = args.work_dir;
        let graph_config = args.graph_config;
        GraphServer::new(work_dir, Some(app_config), graph_config)
    }

    /// Returns the working directory for this server.
    pub fn work_dir(&self) -> &Path {
        self.data.work_dir().path()
    }

    /// Register a custom JWT key resolver (e.g. an SSO/JWKS resolver from an auth extension). When
    /// set, it replaces the static `auth.public_key` for token verification.
    pub fn with_key_resolver(mut self, resolver: Arc<dyn KeyResolver>) -> Self {
        self.key_resolver = Some(resolver);
        self
    }

    /// Takes the lock that keeps a second server from writing to the same working directory.
    /// A server whose graphs are all read-only writes nothing, takes no lock and can share it.
    fn lock_work_dir(&self) -> Result<Option<File>, ServerError> {
        if matches!(self.data.inner.read_only, ReadOnlyGraphs::All) {
            return Ok(None);
        }
        lock_work_dir(self.work_dir()).map(Some)
    }

    /// Returns the resolved application config.
    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    /// The server's graphs. A clone shares them.
    pub fn data(&self) -> &Data {
        &self.data
    }

    /// Set the authorization policy used for graph access checks.
    pub fn with_auth_policy(mut self, policy: Arc<dyn AuthorizationPolicy>) -> Self {
        self.data.set_auth_policy(policy);
        self
    }

    /// Inject arbitrary typed data into the GQL schema (accessible via `ctx.data::<T>()`).
    pub fn with_schema_data<T: Any + Send + Sync + Clone>(mut self, data: T) -> Self {
        self.schema_data_by_type
            .insert(TypeId::of::<T>(), Box::new(data.clone()));
        self.schema_data
            .push(Arc::new(move |sb| sb.data(data.clone())));
        self
    }

    /// Returns the data of type `T` injected with `with_schema_data`.
    pub fn schema_data<T: Any>(&self) -> Option<&T> {
        self.schema_data_by_type
            .get(&TypeId::of::<T>())?
            .downcast_ref()
    }

    /// Run `hook` once when the server starts, in the order added and before its schema is built.
    pub fn with_on_start<F, Fut>(mut self, hook: F) -> Self
    where
        F: FnOnce(GraphServer) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GraphServer, ServerError>> + Send + 'static,
    {
        self.start_hooks
            .push(Box::new(move |server| hook(server).boxed()));
        self
    }

    /// Add a check to `/ready`, which answers 200 only while every check returns true.
    pub fn with_ready_check(self, check: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.with_ready_reason(move || (!check()).then(String::new))
    }

    /// Add a check to `/ready` that returns why the server is not ready, or none when it is. The
    /// answer of `/ready` gives the first reason as `reason`.
    pub fn with_ready_reason(
        mut self,
        check: impl Fn() -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.ready_checks.push(Arc::new(check));
        self
    }

    /// Wrap the endpoint that answers GraphQL requests. `wrap` gets the endpoint that runs a
    /// request on this server and returns the one that is served.
    pub fn with_graphql_wrapper(
        mut self,
        wrap: impl FnOnce(BoxEndpoint<'static>) -> BoxEndpoint<'static> + Send + Sync + 'static,
    ) -> Self {
        self.graphql_wrappers.push(Box::new(wrap));
        self
    }

    /// Serve `endpoint` at `path`, beside the server's own routes. The route is served as it is:
    /// no token is checked for it, and it stays at `path`, not under the server's base path. A
    /// path the server already serves fails the start.
    pub fn with_route(mut self, path: &str, endpoint: BoxEndpoint<'static>) -> Self {
        self.routes.push((path.to_owned(), endpoint));
        self
    }

    /// Add `layer` to the process-wide log subscriber while the server runs, or fail the start if Raphtory does not hold it.
    pub fn with_log_layer(mut self, layer: impl Layer<Registry> + Send + Sync + 'static) -> Self {
        self.log_layers.push(Box::new(layer));
        self
    }

    /// While the server runs, also log events whose target starts with `source`, at `level` or
    /// above, whatever the log level; fails the start as [`Self::with_log_layer`] does.
    pub fn with_log_source(mut self, source: &str, level: Level) -> Self {
        self.log_sources.push((source.to_owned(), level));
        self
    }

    /// For background tasks: `changed()` on it fails once the server stops or is dropped unstarted.
    pub fn stop_signal(&self) -> watch::Receiver<()> {
        self.stop.subscribe()
    }

    /// Inject resolver plugins into hte GQL schema
    pub fn with_schema_plugin(mut self, plugin: impl RegisterPlugin) -> Self {
        self.schema_plugins.push(Box::new(plugin));
        self
    }

    /// Add an async-graphql extension to the schema that serves requests.
    pub fn with_schema_extension(mut self, extension: impl ExtensionFactory) -> Self {
        self.schema_extensions
            .push(Box::new(move |builder| builder.extension(extension)));
        self
    }

    /// Vectorise all the graphs in the server working directory.
    ///
    /// Arguments:
    ///   * name - the name of the graph to vectorise.
    ///   * template - the template to use for creating documents.
    ///
    /// Returns:
    /// A new server object containing the vectorised graphs.
    #[cfg(feature = "vectors")]
    pub async fn vectorise_all_graphs(
        &self,
        template: &DocumentTemplate,
        embeddings: OpenAIEmbeddings,
    ) -> Result<(), GQLError> {
        let vector_cache = self.data.inner.vector_cache.resolve().await?;
        let model = vector_cache.openai(embeddings.into(), None).await?;
        for folder in self.data.get_all_graph_folders().await {
            self.data
                .vectorise_folder(folder.local_path(), template, model.clone())
                .await?;
        }
        Ok(())
    }

    /// Vectorise the graph 'name' in the server working directory.
    ///
    /// Arguments:
    ///   * path - the path of the graph to vectorise.
    ///   * template - the template to use for creating documents.
    #[cfg(feature = "vectors")]
    pub async fn vectorise_graph(
        &self,
        path: &str,
        template: &DocumentTemplate,
        embeddings: OpenAIEmbeddings,
    ) -> Result<(), GQLError> {
        let vector = self.data.inner.vector_cache.resolve();
        let model = vector.await?.openai(embeddings.into(), None).await?;
        self.data.vectorise_folder(path, template, model).await
    }

    /// Start the server on the default port and return a handle to it.
    /// If the default port is in use,
    pub async fn start(self) -> IoResult<RunningGraphServer> {
        match TcpListener::bind(format!("0.0.0.0:{DEFAULT_PORT}"))
            .into_acceptor()
            .await
        {
            Ok(acceptor) => self.start_with_acceptor(acceptor).await,
            Err(err) => {
                if matches!(err.kind(), ErrorKind::AddrInUse) {
                    warn!("Default port {DEFAULT_PORT} already in use, retrying with port=0");
                    self.start_with_port(0).await
                } else {
                    Err(err)
                }
            }
        }
    }

    /// Start the server on the given port and return a handle to it.
    pub async fn start_with_port(self, port: u16) -> IoResult<RunningGraphServer> {
        let acceptor = TcpListener::bind(format!("0.0.0.0:{port}"))
            .into_acceptor()
            .await?;
        self.start_with_acceptor(acceptor).await
    }
    async fn start_with_acceptor(self, acceptor: TcpAcceptor) -> IoResult<RunningGraphServer> {
        // taken first, so that a start refused for its working directory runs no hook
        let work_dir_lock = self.lock_work_dir()?;
        // declared after the lock, so that a failed start drops the server, flushing it, first
        let mut server = self;
        while !server.start_hooks.is_empty() {
            let hook = server.start_hooks.remove(0);
            server = hook(server).await?;
        }
        // Setup opentelemetry tracing and logging providers.
        let config = server.config.clone();
        let filter = config.logging.get_log_env();
        let tracer_name = config.tracing.service_name.clone();
        let tp = config.tracing.tracer_provider().await?;

        let log_level = &config.logging.log_level;
        let logger = install_global_logger(Some(log_level), |base| {
            let registry = base
                .with(SourceFilter(filter))
                .with(fmt::layer().pretty().with_span_events(FmtSpan::NONE));
            let traced = tp.clone().map(|(span, log)| {
                let spans =
                    tracing_opentelemetry::layer().with_tracer(span.tracer(tracer_name.clone()));
                spans.and_then(OpenTelemetryTracingBridge::new(&log))
            });
            registry.with(traced)
        });
        let (in_force, level_applied) = match &logger {
            GlobalLogger::Installed => (None, true),
            GlobalLogger::Raphtory { log_level: Some(in_force) } => (
                Some(format!("Logging was set up earlier in this process by Raphtory, at log level {in_force}, and stays in force")),
                in_force.eq_ignore_ascii_case(log_level),
            ),
            GlobalLogger::Raphtory { log_level: None } => (
                Some("Logging was set up earlier in this process by Raphtory, with no log level of its own, and stays in force".to_owned()),
                false,
            ),
            GlobalLogger::Foreign => (
                Some("This process already has a log subscriber that Raphtory did not install".to_owned()),
                false,
            ),
        };
        let mut lost = Vec::new();
        if !level_applied {
            lost.push(format!("its log level {log_level}"));
        }
        if in_force.is_some() && tp.is_some() {
            lost.push("the log export and span layer of its tracing config (its GraphQL request spans are still exported)".to_owned());
        }
        if let Some(in_force) = in_force.filter(|_| !lost.is_empty()) {
            let message = format!(
                "{in_force}; not applied for this server: {}",
                lost.join(", ")
            );
            // the logging in force may filter out warnings
            if tracing::enabled!(tracing::Level::WARN) {
                warn!("{message}");
            } else {
                eprintln!("{message}");
            }
        }

        let log_layers = take(&mut server.log_layers);
        let log_sources = take(&mut server.log_sources);
        let log_layers = match log_layers.is_empty() && log_sources.is_empty() {
            true => None,
            false => Some(
                add_global_log_layers(log_layers, log_sources)
                    .map_err(|_| ServerError::LogSubscriberNotRaphtorys)?,
            ),
        };
        let work_dir = server.work_dir().to_path_buf();
        let stop = server.stop.clone();

        // it is important that this runs after algorithms have been pushed to PLUGIN_ALGOS static variable
        let app = server
            .generate_endpoint(tp.clone().map(|(tp, _)| tp.tracer(tracer_name)))
            .await?;

        let (signal_sender, signal_receiver) = mpsc::channel(1);

        let actual_port = acceptor
            .local_addr()
            .into_iter()
            .next()
            .unwrap()
            .as_socket_addr()
            .unwrap()
            .port();
        let stopping = Arc::new(AtomicBool::new(false));
        let cut_off = Arc::new(AtomicBool::new(false));
        let app = app.around({
            let (stopping, cut_off) = (stopping.clone(), cut_off.clone());
            move |endpoint, request| {
                let (stopping, cut_off) = (stopping.clone(), cut_off.clone());
                async move {
                    let mut in_flight = InFlight {
                        stopping,
                        cut_off,
                        answered: false,
                    };
                    let response = endpoint.call(request).await;
                    in_flight.answered = true;
                    response
                }
            }
        });
        let server_task = async move {
            let termination = async move {
                server_termination(signal_receiver, tp).await;
                stopping.store(true, Ordering::Release);
                drop(stop);
            };
            let result = Server::new_with_acceptor(acceptor)
                .run_with_graceful_shutdown(app, termination, Some(SHUTDOWN_GRACE))
                .await;
            // released only now, after the server has dropped its graphs, which flushes them
            drop(work_dir_lock);
            drop(log_layers);
            if cut_off.load(Ordering::Acquire) {
                let error = format!(
                    "Requests were still running {}s after the server was told to stop, and were cut off",
                    SHUTDOWN_GRACE.as_secs()
                );
                error!("{error}");
                return Err(io::Error::new(ErrorKind::TimedOut, error));
            }
            result
        };
        let server_result = AbortOnDrop(tokio::spawn(server_task));

        info!("UI listening on 0.0.0.0:{actual_port}, live at: http://localhost:{actual_port}");
        debug!(
            "Server configurations: {}",
            json!({
                "config": config,
                "work_dir": work_dir
            })
        );

        Ok(RunningGraphServer {
            signal_sender,
            server_result,
            port: actual_port,
        })
    }

    /// A schema over `data` with no mutations and none of the server's query limits, for an
    /// extension that runs its own queries. It has the schema plugins and data added so far.
    pub fn query_schema(&self, data: Data) -> SchemaBuilder {
        let builder = App::create_query_schema_with_plugins(&self.schema_plugins).data(data);
        (self.schema_data.iter()).fold(builder, |builder, inject| inject(builder))
    }

    pub fn build_schema(self, tracer: Option<Tracer>) -> Result<Schema, ServerError> {
        let schema_cfg = &self.config.schema;

        let mut schema_builder = App::create_schema_with_plugins(&self.schema_plugins)
            .data(self.data)
            .data(self.config.concurrency);
        #[cfg(feature = "rdf")]
        {
            schema_builder = schema_builder.data(self.config.rdf);
        }

        for inject in &self.schema_data {
            schema_builder = inject(schema_builder);
        }
        for extend in self.schema_extensions {
            schema_builder = extend(schema_builder);
        }
        schema_builder = schema_builder.extension(MutationAuth);
        if let Some(depth) = schema_cfg.max_query_depth {
            schema_builder = schema_builder.limit_depth(depth);
        }
        if let Some(complexity) = schema_cfg.max_query_complexity {
            schema_builder = schema_builder.limit_complexity(complexity);
        }
        if let Some(recursive_depth) = schema_cfg.max_recursive_depth {
            schema_builder = schema_builder.limit_recursive_depth(recursive_depth);
        }
        if let Some(max_directives) = schema_cfg.max_directives_per_field {
            schema_builder = schema_builder.limit_directives(max_directives);
        }
        if schema_cfg.disable_introspection {
            schema_builder = schema_builder.disable_introspection();
        }
        let trace_level = self.config.tracing.level.clone();
        if let Some(t) = tracer {
            schema_builder
                .extension(OpenTelemetry::new(t, trace_level))
                .finish()
        } else {
            schema_builder.finish()
        }
        .map_err(|e| SchemaError(e.to_string()))
    }

    async fn generate_endpoint(
        mut self,
        tracer: Option<Tracer>,
    ) -> Result<impl Endpoint, ServerError> {
        let config = self.config.clone();
        let key_resolver = self.key_resolver.clone();
        let ready_checks = take(&mut self.ready_checks);
        let wrappers = take(&mut self.graphql_wrappers);
        let routes = take(&mut self.routes);
        #[cfg(feature = "rdf")]
        let jobs = RdfJobs::new(&config.concurrency);
        #[cfg(feature = "rdf")]
        let server = self.with_schema_data(jobs.clone());
        #[cfg(not(feature = "rdf"))]
        let server = self;
        let schema = server.build_schema(tracer)?;
        let graphql = Arc::new(AuthenticatedGraphQL::new(
            schema,
            config.clone(),
            key_resolver,
        ));
        let served = wrappers
            .into_iter()
            .fold(graphql.clone().boxed(), |endpoint, wrap| wrap(endpoint));

        let app = Route::new()
            .nest(
                "/",
                PublicFilesEndpoint::new(
                    config.public_dir.clone(),
                    config.schema.disable_ui,
                    served,
                )
                .with_base_path(config.base_path.clone()),
            )
            .at("/health", get(health))
            .at(
                "/ready",
                get(make_sync(move |_| {
                    ready(ready_checks.iter().find_map(|check| check()))
                })),
            )
            .at("/version", get(version));
        let mut app = app;
        for (path, endpoint) in routes {
            app = app
                .try_at(&path, endpoint)
                .map_err(|e| ServerError::EndpointError(format!("route {path}: {e}")))?;
        }
        let app = app.with(Cors::new());
        // `Cors` replaces `Vary`, so `Vary: Accept` is added outside it
        #[cfg(feature = "rdf")]
        let app = if config.schema.disable_rdf || config.schema.disable_sparql_endpoint {
            // registered anyway so that `/` (the UI or GraphQL) does not answer it
            Route::new().at("/sparql/*path", make_sync(|_| StatusCode::NOT_FOUND))
        } else {
            Route::new().at(
                "/sparql/*path",
                SparqlEndpoint::new(graphql, &config.concurrency, jobs)
                    .with(Cors::new())
                    .with(SetHeader::new().appending(VARY, "Accept")),
            )
        }
        .nest_no_strip("/", app);
        Ok(app.with(Compression::new().with_quality(CompressionLevel::Fastest)))
    }

    /// Run the server on the default port until completion.
    pub async fn run(self) -> IoResult<()> {
        self.start().await?.wait().await
    }

    /// Run the server on the given port until completion.
    pub async fn run_with_port(self, port: u16) -> IoResult<()> {
        self.start_with_port(port).await?.wait().await
    }
}

/// A request being answered. Dropped unanswered while the server is stopping, it was cut off
/// at the shutdown deadline, which poem does not report.
struct InFlight {
    stopping: Arc<AtomicBool>,
    cut_off: Arc<AtomicBool>,
    answered: bool,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if !self.answered && self.stopping.load(Ordering::Acquire) {
            self.cut_off.store(true, Ordering::Release);
        }
    }
}

#[derive(Debug)]
pub struct AbortOnDrop<T>(pub JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Deref for AbortOnDrop<T> {
    type Target = JoinHandle<T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = <JoinHandle<T> as Future>::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// A Raphtory server handler
#[derive(Debug)]
pub struct RunningGraphServer {
    signal_sender: Sender<()>,
    server_result: AbortOnDrop<IoResult<()>>,
    port: u16,
}

impl RunningGraphServer {
    /// Stop the server.
    pub async fn stop(&self) {
        let _ignored = self.signal_sender.send(()).await;
    }

    /// Wait until server completion.
    pub async fn wait(self) -> IoResult<()> {
        self.server_result.await.expect("Server panicked")
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    // TODO: make this optional with some python feature flag
    pub fn _get_sender(&self) -> &Sender<()> {
        &self.signal_sender
    }
}

async fn server_termination(
    mut internal_signal: Receiver<()>,
    // unused with `integration-test`, where the exporters are kept alive across tests
    #[cfg_attr(feature = "integration-test", allow(unused_variables))] tp: Option<(
        SdkTracerProvider,
        SdkLoggerProvider,
    )>,
) {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    let internal_terminate = async {
        internal_signal.recv().await;
    };
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
        _ = internal_terminate => {},
    }
    // Stop global tracing exporters on server shutdown, except for when running
    // integration tests, where they are reused across multiple tests.
    #[cfg(not(feature = "integration-test"))]
    match tp {
        None => {}
        Some((tp, lp)) => {
            tokio::task::spawn_blocking(move || {
                let res = tp.shutdown();
                if let Err(e) = res {
                    tracing::error!("Failed to shut down tracing provider: {:?}", e);
                }
                let res = lp.shutdown();
                if let Err(e) = res {
                    tracing::error!("Failed to shut down logging provider: {:?}", e);
                }
            })
            .await
            .unwrap();
        }
    }
}

#[cfg(test)]
mod hook_tests;
#[cfg(test)]
mod start_hook_tests;

#[cfg(test)]
mod server_tests {
    use crate::{config::app_config::AppConfigBuilder, server::GraphServer};
    use chrono::prelude::*;
    use poem::{endpoint::make_sync, http::StatusCode, Endpoint, EndpointExt, IntoResponse};
    use raphtory::prelude::Args;
    use raphtory_api::core::utils::logging::global_info_logger;
    use serde_json::json;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use tempfile::tempdir;
    use tokio::time::{sleep, timeout, Duration};
    use tracing::info;

    #[cfg(feature = "vectors")]
    use crate::client::remote_client::RemoteClient;
    #[cfg(feature = "vectors")]
    use parking_lot::Mutex;
    #[cfg(feature = "vectors")]
    use poem::{listener::TcpAcceptor, post, web::Json, Route, Server};
    #[cfg(feature = "vectors")]
    use raphtory::prelude::*;
    #[cfg(feature = "vectors")]
    use raphtory_vectors::{storage::OpenAIEmbeddings, template::DocumentTemplate};
    #[cfg(feature = "vectors")]
    use serde_json::Value;
    #[cfg(feature = "vectors")]
    use url::Url;

    #[tokio::test]
    async fn test_public_dir_serves_index_for_subpages() {
        let work_dir = tempdir().unwrap();
        let public_dir = tempdir().unwrap();
        std::fs::write(public_dir.path().join("index.html"), "<html>ui</html>").unwrap();

        let app_config = AppConfigBuilder::new()
            .with_public_dir(Some(public_dir.path().to_path_buf()))
            .build();
        let server = GraphServer::new(
            work_dir.path().to_path_buf(),
            Some(app_config),
            Args::default(),
        )
        .unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();

        for path in ["/", "/graphs", "/graphs/nested/route"] {
            let resp = reqwest::get(format!("http://localhost:{port}{path}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 200, "GET {path}");
            assert_eq!(resp.text().await.unwrap(), "<html>ui</html>", "GET {path}");
        }

        running.stop().await
    }

    /// A reverse proxy that serves the server on `upstream_port` under `prefix` and nothing else.
    /// It strips the prefix before it forwards a request, as such proxies commonly do.
    async fn start_prefix_proxy(
        prefix: &'static str,
        upstream_port: u16,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        use poem::{
            endpoint::make,
            http::StatusCode,
            listener::{Acceptor, Listener, TcpListener},
            Request, Response, Route, Server,
        };

        let forward = make(move |mut req: Request| async move {
            let path = req.uri().path_and_query().map_or("/", |path| path.as_str());
            let url = format!("http://localhost:{upstream_port}{path}");
            let method = reqwest::Method::from_bytes(req.method().as_str().as_bytes()).unwrap();
            let body = req.take_body().into_bytes().await.unwrap();
            let upstream = reqwest::Client::new()
                .request(method, url)
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            let status = StatusCode::from_u16(upstream.status().as_u16()).unwrap();
            let content_type = upstream.headers()["content-type"]
                .to_str()
                .unwrap()
                .to_owned();
            Response::builder()
                .status(status)
                .content_type(content_type)
                .body(upstream.bytes().await.unwrap())
        });

        let acceptor = TcpListener::bind("127.0.0.1:0")
            .into_acceptor()
            .await
            .unwrap();
        let port = acceptor.local_addr()[0].as_socket_addr().unwrap().port();
        // `nest` strips the prefix; any path outside it is a 404
        let app = Route::new().nest(prefix, forward);
        let proxy = tokio::spawn(async move {
            Server::new_with_acceptor(acceptor).run(app).await.unwrap();
        });
        (port, proxy)
    }

    #[tokio::test]
    async fn test_graph_is_reachable_behind_a_path_prefix_proxy() {
        use raphtory::prelude::*;

        // Long, and with segments named like the UI's own routes (`graph`, `search`).
        const PREFIX: &str = "/proxy/org-1234567890/graph/search/app_01-ab/8080";

        let work_dir = tempdir().unwrap();
        let graph = Graph::new();
        graph.add_edge(1, "a", "b", NO_PROPS, None).unwrap();
        std::fs::create_dir(work_dir.path().join("folder")).unwrap();
        graph
            .encode(work_dir.path().join("folder").join("graph"))
            .unwrap();

        let app_config = AppConfigBuilder::new()
            .with_base_path(Some(PREFIX.to_owned()))
            .build();
        let server = GraphServer::new(
            work_dir.path().to_path_buf(),
            Some(app_config),
            Args::default(),
        )
        .unwrap();
        let graphs = server.data().clone();
        let running = server.start_with_port(0).await.unwrap();
        let (proxy_port, proxy) = start_prefix_proxy(PREFIX, running.port()).await;
        let site = format!("http://localhost:{proxy_port}");
        let client = reqwest::Client::new();

        // Every page the UI can be loaded at tells it the prefix it is served under.
        let tag = format!(r#"<meta name="raphtory-base-path" content="{PREFIX}" />"#);
        for page in [
            "/",
            "/search",
            "/graph/folder/graph",
            "/saved-graphs/folder",
        ] {
            let resp = reqwest::get(format!("{site}{PREFIX}{page}")).await.unwrap();
            assert_eq!(resp.status(), 200, "GET {page}");
            let html = resp.text().await.unwrap();
            assert_eq!(html.matches(&tag).count(), 1, "GET {page}");
        }

        // The graph comes back from the address the UI builds out of that prefix.
        let query = r#"{"query":"{ graph(path: \"folder/graph\") { nodes { list { name } } } }"}"#;
        let resp = client
            .post(format!("{site}{PREFIX}/graphql"))
            .header("content-type", "application/json")
            .body(query)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let data: serde_json::Value = resp.json().await.unwrap();
        assert_eq!(
            data["data"]["graph"]["nodes"]["list"],
            serde_json::json!([{ "name": "a" }, { "name": "b" }]),
            "{data}"
        );

        // Outside the prefix there is no server: the address the UI used before this setting.
        let get = reqwest::get(format!("{site}/graph/folder/graph"))
            .await
            .unwrap();
        assert_eq!(get.status(), 404);
        let post = client
            .post(format!("{site}/graphql"))
            .body(query)
            .send()
            .await
            .unwrap();
        assert_eq!(post.status(), 404);

        proxy.abort();
        running.stop().await;
        running.wait().await.unwrap();
        // Drain cached graphs before the temporary working directory disappears.
        graphs.inner.cache.flush_and_clear();
    }

    // It reads /health, which fails while another test jams the process-global pools.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn test_disable_ui_serves_api_not_ui() {
        let _serial = crate::rayon::TEST_SERIAL.lock();
        let work_dir = tempdir().unwrap();
        let app_config = AppConfigBuilder::new().with_disable_ui(true).build();
        let server = GraphServer::new(
            work_dir.path().to_path_buf(),
            Some(app_config),
            Args::default(),
        )
        .unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();

        // The UI is gone on every GET path.
        for path in ["/", "/graphs", "/index.html"] {
            let resp = reqwest::get(format!("http://localhost:{port}{path}"))
                .await
                .unwrap();
            assert_eq!(resp.status(), 404, "GET {path}");
        }

        // The server still answers: health check works.
        let health = reqwest::get(format!("http://localhost:{port}/health"))
            .await
            .unwrap();
        assert_eq!(health.status(), 200);

        // ...and the GraphQL API (POST) works.
        let api = reqwest::Client::new()
            .post(format!("http://localhost:{port}/"))
            .header("content-type", "application/json")
            .body(r#"{"query":"{__typename}"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(api.status(), 200);

        running.stop().await
    }

    #[tokio::test]
    async fn test_schema_data_is_returned_by_type() {
        let work_dir = tempdir().unwrap();
        let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_schema_data(7usize);

        assert_eq!(server.schema_data::<usize>(), Some(&7));
        assert_eq!(server.schema_data::<String>(), None);
    }

    #[tokio::test]
    async fn test_ready_follows_its_checks() {
        let work_dir = tempdir().unwrap();
        let flag = Arc::new(AtomicBool::new(false));
        let check = flag.clone();
        let running = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_ready_check(move || check.load(Ordering::Acquire))
            .start_with_port(0)
            .await
            .unwrap();
        let url = format!("http://localhost:{}/ready", running.port());

        let not_ready = reqwest::get(&url).await.unwrap();
        assert_eq!(not_ready.status(), 503);
        assert_eq!(not_ready.text().await.unwrap(), r#"{"ready":false}"#);
        flag.store(true, Ordering::Release);
        assert_eq!(reqwest::get(&url).await.unwrap().status(), 200);

        running.stop().await
    }

    #[tokio::test]
    async fn test_ready_gives_the_reason_of_a_check() {
        let work_dir = tempdir().unwrap();
        let flag = Arc::new(AtomicBool::new(false));
        let check = flag.clone();
        let running = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_ready_check(|| true)
            .with_ready_reason(move || {
                (!check.load(Ordering::Acquire)).then(|| "still loading".to_owned())
            })
            .start_with_port(0)
            .await
            .unwrap();
        let url = format!("http://localhost:{}/ready", running.port());

        let not_ready = reqwest::get(&url).await.unwrap();
        assert_eq!(not_ready.status(), 503);
        let body = r#"{"ready":false,"reason":"still loading"}"#;
        assert_eq!(not_ready.text().await.unwrap(), body);
        flag.store(true, Ordering::Release);
        let ready = reqwest::get(&url).await.unwrap();
        assert_eq!(ready.status(), 200);
        assert_eq!(ready.text().await.unwrap(), r#"{"ready":true}"#);

        running.stop().await
    }

    #[tokio::test]
    async fn test_graphql_wrapper_sees_requests_and_the_inner_endpoint() {
        let work_dir = tempdir().unwrap();
        let running = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_graphql_wrapper(|inner| {
                inner
                    .around(|inner, request| async move {
                        if request.header("x-refuse").is_some() {
                            return Ok(StatusCode::IM_A_TEAPOT.into_response());
                        }
                        inner.call(request).await
                    })
                    .boxed()
            })
            .start_with_port(0)
            .await
            .unwrap();
        let post = || {
            reqwest::Client::new()
                .post(format!("http://localhost:{}/", running.port()))
                .json(&json!({ "query": "{ version }" }))
        };

        let refused = post().header("x-refuse", "1").send().await.unwrap();
        assert_eq!(refused.status(), 418);
        let passed = post().send().await.unwrap();
        assert_eq!(passed.status(), 200);
        assert!(passed.text().await.unwrap().contains(r#""version""#));

        running.stop().await
    }

    #[tokio::test]
    async fn test_an_added_route_is_served() {
        let work_dir = tempdir().unwrap();
        let running = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
            .unwrap()
            .with_route("/extra", make_sync(|_| "extra").map_to_response().boxed())
            .start_with_port(0)
            .await
            .unwrap();
        let url = format!("http://localhost:{}/extra", running.port());
        assert_eq!(
            reqwest::get(&url).await.unwrap().text().await.unwrap(),
            "extra"
        );

        running.stop().await
    }

    #[tokio::test]
    async fn test_stop_signal_fires_on_stop_and_on_drop() {
        let work_dir = tempdir().unwrap();
        let new = || GraphServer::new(work_dir.path().to_path_buf(), None, Args::default());

        let unstarted = new().unwrap();
        let mut stop = unstarted.stop_signal();
        drop(unstarted);
        assert!(stop.changed().await.is_err());

        let server = new().unwrap();
        let mut stop = server.stop_signal();
        let running = server.start_with_port(0).await.unwrap();
        assert!(timeout(Duration::from_millis(300), stop.changed())
            .await
            .is_err());
        running.stop().await;
        assert!(timeout(Duration::from_secs(5), stop.changed())
            .await
            .unwrap()
            .is_err());
    }

    #[tokio::test]
    async fn test_work_dir_is_locked_while_a_server_runs() {
        let work_dir = tempdir().unwrap();
        let work_dir = work_dir.path();
        let start = |read_only| async move {
            let config = AppConfigBuilder::new()
                .with_cache_read_only(read_only)
                .build();
            GraphServer::new(work_dir.to_path_buf(), Some(config), Args::default())
                .unwrap()
                .start_with_port(0)
                .await
        };
        let running = start(false).await.unwrap();

        let error = start(false).await.unwrap_err().to_string();
        assert!(error.contains("already in use"), "{error}");
        assert!(error.contains(work_dir.to_str().unwrap()), "{error}");
        // a read-only server writes nothing and shares the directory
        let read_only = start(true).await.unwrap();
        read_only.stop().await;
        read_only.wait().await.unwrap();

        running.stop().await;
        running.wait().await.unwrap();
        let restarted = start(false).await.unwrap();
        restarted.stop().await;
        restarted.wait().await.unwrap();
    }

    // Pometry/v4-storage#167: a request that never completes must not keep the server up.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn test_stop_does_not_wait_forever_for_a_stuck_request() {
        let _serial = crate::rayon::TEST_SERIAL.lock();
        let work_dir = tempdir().unwrap();
        let server =
            GraphServer::new(work_dir.path().to_path_buf(), None, Args::default()).unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();

        let jam = std::sync::Arc::new(parking_lot::Mutex::new(()));
        let guard = jam.lock();
        let jam_clone = jam.clone();
        crate::rayon::WRITE_POOL.spawn_broadcast(move |_| drop(jam_clone.lock()));
        // waits on the jammed write pool
        let stuck = tokio::spawn(reqwest::get(format!(
            "http://localhost:{port}/health?timeout=600"
        )));
        sleep(Duration::from_millis(500)).await;

        running.stop().await;
        let stopped = tokio::time::timeout(Duration::from_secs(20), running.wait()).await;
        drop(guard);
        let error = stopped
            .expect("the server did not stop while a request was stuck")
            .expect_err("a request cut off at the deadline was not reported");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(stuck.await.unwrap().is_err());
    }

    // Builds a GraphQL batch request body containing `n` trivial queries.
    fn batch_body(n: usize) -> String {
        let queries = std::iter::repeat_n(r#"{"query":"{__typename}"}"#, n)
            .collect::<Vec<_>>()
            .join(",");
        format!("[{queries}]")
    }

    async fn post_batch(port: u16, n: usize) -> reqwest::StatusCode {
        reqwest::Client::new()
            .post(format!("http://localhost:{port}/"))
            .header("content-type", "application/json")
            .body(batch_body(n))
            .send()
            .await
            .unwrap()
            .status()
    }

    // Regression test for the batch-amplification DoS: a single HTTP request must not
    // be able to smuggle an unbounded number of GraphQL operations past request-level
    // throttling. Verifies both the secure default cap and an explicit override.
    #[tokio::test]
    async fn test_batch_size_limit_enforced() {
        let work_dir = tempdir().unwrap();
        // Default config: max_batch_size defaults to 10.
        let server =
            GraphServer::new(work_dir.path().to_path_buf(), None, Args::default()).unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();

        // At the default cap: allowed.
        assert_eq!(post_batch(port, 10).await, reqwest::StatusCode::OK);
        // One over the default cap: rejected.
        assert_eq!(post_batch(port, 11).await, reqwest::StatusCode::BAD_REQUEST);
        running.stop().await;

        // Explicit lower cap is honoured.
        let work_dir = tempdir().unwrap();
        let app_config = AppConfigBuilder::new().with_max_batch_size(Some(2)).build();
        let server = GraphServer::new(
            work_dir.path().to_path_buf(),
            Some(app_config),
            Args::default(),
        )
        .unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();

        assert_eq!(post_batch(port, 2).await, reqwest::StatusCode::OK);
        assert_eq!(post_batch(port, 3).await, reqwest::StatusCode::BAD_REQUEST);
        running.stop().await;

        // A single (non-batched) query is never treated as a batch and is unaffected.
        let work_dir = tempdir().unwrap();
        let app_config = AppConfigBuilder::new().with_max_batch_size(Some(2)).build();
        let server = GraphServer::new(
            work_dir.path().to_path_buf(),
            Some(app_config),
            Args::default(),
        )
        .unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();
        let status = reqwest::Client::new()
            .post(format!("http://localhost:{}/", port))
            .header("content-type", "application/json")
            .body(r#"{"query":"{__typename}"}"#)
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, reqwest::StatusCode::OK);
        running.stop().await;
    }

    #[tokio::test]
    async fn test_server_start_stop() {
        global_info_logger();
        let tmp_dir = tempdir().unwrap();
        let server = GraphServer::new(tmp_dir.path().to_path_buf(), None, Args::default()).unwrap();
        info!("Calling start at time {}", Local::now());
        let handler = server.start_with_port(0);
        sleep(Duration::from_secs(1)).await;
        info!("Calling stop at time {}", Local::now());
        handler.await.unwrap().stop().await
    }

    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_server_start_with_failing_embedding() {
        let tmp_dir = tempdir().unwrap();
        let graph = Graph::new();
        graph.add_node(0, 0, NO_PROPS, None, None).unwrap();
        graph.encode(tmp_dir.path().join("g")).unwrap();

        global_info_logger();
        let server = GraphServer::new(tmp_dir.path().to_path_buf(), None, Args::default()).unwrap();
        let template = DocumentTemplate {
            node_template: Some("{{ name }}".to_owned()),
            ..Default::default()
        };
        let model = OpenAIEmbeddings::new("whatever", "wrong-api-base");
        let result = server.vectorise_all_graphs(&template, model).await;
        assert!(result.is_err());
        let handler = server.start_with_port(0);
        sleep(Duration::from_secs(5)).await;
        handler.await.unwrap().stop().await
    }

    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_embedding_api_key_header_is_sent_to_the_embedding_api() {
        let seen_keys = Arc::new(Mutex::new(Vec::<String>::new()));
        let recorder = seen_keys.clone();
        let embeddings_api = poem::endpoint::make(move |req: poem::Request| {
            let recorder = recorder.clone();
            async move {
                let key = req.header("authorization").unwrap_or_default().to_owned();
                recorder.lock().push(key);
                let body: Value = req.into_body().into_json().await.unwrap();
                let data: Vec<_> = (0..body["input"].as_array().unwrap().len())
                    .map(|index| json!({"object": "embedding", "index": index, "embedding": [1.0, 2.0]}))
                    .collect();
                Json(json!({
                    "object": "list",
                    "data": data,
                    "model": "",
                    "usage": {"prompt_tokens": 0, "total_tokens": 0},
                }))
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_port = listener.local_addr().unwrap().port();
        tokio::spawn(
            Server::new_with_acceptor(TcpAcceptor::from_tokio(listener).unwrap())
                .run(Route::new().at("/embeddings", post(embeddings_api))),
        );

        let tmp_dir = tempdir().unwrap();
        let graph = Graph::new();
        graph.add_node(0, "a", NO_PROPS, None, None).unwrap();
        graph.encode(tmp_dir.path().join("g")).unwrap();
        let server = GraphServer::new(tmp_dir.path().to_path_buf(), None, Args::default()).unwrap();
        let template = DocumentTemplate {
            node_template: Some("{{ name }}".to_owned()),
            ..Default::default()
        };
        let model = OpenAIEmbeddings::new("whatever", format!("http://localhost:{api_port}"));
        server.vectorise_graph("g", &template, model).await.unwrap();
        let running = server.start_with_port(0).await.unwrap();

        let search = |text: &str| {
            format!(
                r#"{{ vectorisedGraph(path: "g") {{ nodesBySimilarity(query: "{text}", limit: 1) {{ getDocuments {{ content }} }} }} }}"#
            )
        };
        let url = Url::parse(&format!("http://localhost:{}/", running.port())).unwrap();
        let client = RemoteClient::new(url, None);

        let with_key = client.with_embedding_api_key("caller-key");
        with_key
            .query(&search("with key"), json!({}))
            .await
            .unwrap();
        assert_eq!(seen_keys.lock().last().unwrap(), "Bearer caller-key");

        client
            .query(&search("without key"), json!({}))
            .await
            .unwrap();
        assert_ne!(seen_keys.lock().last().unwrap(), "Bearer caller-key");
        running.stop().await;
    }
}
