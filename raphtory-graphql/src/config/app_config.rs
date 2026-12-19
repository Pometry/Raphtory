use super::auth_config::{AuthConfig, AuthConfigFieldName, PublicKeyError};
#[cfg(feature = "rdf")]
use crate::config::rdf_config::{RdfConfig, RdfConfigFieldName};
use crate::{
    cli::ConfigArgs,
    config::{
        cache_config::{CacheConfig, CacheConfigFieldName},
        concurrency_config::{ConcurrencyConfig, ConcurrencyConfigFieldName},
        log_config::{LoggingConfig, LoggingConfigFieldName},
        otlp_config::{TracingConfig, TracingConfigFieldName, TracingLevel, TracingProtocol},
        parquet_config::{ParquetConfig, ParquetConfigFieldName},
        schema_config::{SchemaConfig, SchemaConfigFieldName},
    },
    plugin::server::extension::{ArgExtensions, BoxedExtension, ServerExtensionImpl},
    server::ServerError,
};
use config::{Config, ConfigError, File};
use field_types::FieldName;
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    error::Error,
    fmt::Display,
    io,
    path::{Path, PathBuf},
};

#[derive(Debug, Default, Deserialize, PartialEq, Clone, Serialize, FieldName)]
pub struct AppConfig {
    pub logging: LoggingConfig,
    pub cache: CacheConfig,
    pub tracing: TracingConfig,
    pub auth: AuthConfig,
    pub concurrency: ConcurrencyConfig,
    pub schema: SchemaConfig,
    pub parquet: ParquetConfig,
    #[cfg(feature = "rdf")]
    pub rdf: RdfConfig,
    pub public_dir: Option<PathBuf>,
    /// The path prefix the server is reached under behind a reverse proxy, e.g. `/proxy/1736`.
    pub base_path: Option<String>,
    /// The server extensions to apply first, in order. One can use what those before it added.
    pub plugin_order: Vec<String>,
    // extensions are top-level and not prefixed with extensions, skip it
    #[serde(flatten)]
    #[field_name(skip)]
    pub extensions: ArgExtensions,
}

impl AppConfig {
    /// The config with each extension replaced by its full schema (every field, not only the set ones).
    pub fn config_schema_json(&self) -> Result<serde_json::Value, ServerError> {
        let mut value = serde_json::to_value(self).map_err(ServerError::config_error)?;
        if let serde_json::Value::Object(map) = &mut value {
            for ext in self.extensions.iter() {
                map.insert(ext.name().to_string(), ext.config_schema()?);
            }
        }
        Ok(value)
    }
}

pub struct AppConfigBuilder {
    config: AppConfig,
}

impl From<AppConfig> for AppConfigBuilder {
    fn from(config: AppConfig) -> Self {
        Self { config }
    }
}

impl Default for AppConfigBuilder {
    fn default() -> Self {
        Self::new()
    }
}

fn invalid_path(path: impl IntoIterator<Item: Display>) -> ServerError {
    let path = path.into_iter().join(".");
    ServerError::ConfigError(ConfigError::Message(format!(
        "Invalid configuration field '{path}'"
    )))
}

fn invalid_value(path: impl IntoIterator<Item: Display>, err: impl Error) -> ServerError {
    let path = path.into_iter().join(".");
    ServerError::ConfigError(ConfigError::Message(format!(
        "Invalid configuration value for field '{path}': {err}"
    )))
}

impl AppConfigBuilder {
    pub fn new() -> Self {
        AppConfig::default().into()
    }

    pub fn new_from_args(server_args: ConfigArgs) -> Result<Self, ServerError> {
        let mut builder = Self::new();
        // initialise extensions with parsed command line arguments
        builder.config.extensions = server_args.extensions;

        if let Some(config_file) = server_args.config_file.clone() {
            builder.load_from_path(config_file)?;
        };
        if let Some(cache_capacity) = server_args.cache_capacity {
            builder.with_cache_capacity(cache_capacity);
        }
        if let Some(cache_max_flush_wait_ms) = server_args.cache_max_flush_wait_ms {
            builder.with_cache_max_flush_wait_ms(Some(cache_max_flush_wait_ms));
        }
        if let Some(read_only_graphs) = server_args.read_only_graphs {
            builder.with_cache_read_only_graphs(Some(read_only_graphs));
        }
        if let Some(log_level) = server_args.log_level.clone() {
            builder.with_log_level(log_level);
        }
        if let Some(tracing) = server_args.tracing {
            builder.with_tracing(tracing);
        }
        if let Some(tracing_level) = server_args.tracing_level.clone() {
            builder.with_tracing_level(tracing_level);
        }
        if let Some(otlp_agent_host) = server_args.otlp_agent_host.clone() {
            builder.with_otlp_agent_host(Some(otlp_agent_host));
        }
        if let Some(otlp_tracing_service_name) = server_args.otlp_tracing_service_name.clone() {
            builder.with_otlp_tracing_service_name(otlp_tracing_service_name);
        }
        if let Some(otlp_transport_protocol) = server_args.otlp_transport_protocol.clone() {
            builder.with_otlp_transport_protocol(otlp_transport_protocol);
        }
        if let Some(otlp_transport_headers) = server_args.otlp_transport_headers.clone() {
            builder.with_otlp_transport_headers(otlp_transport_headers);
        }
        if let Some(otlp_transport_certificate) = server_args.otlp_transport_certificate.clone() {
            builder.with_otlp_transport_certificate(Some(otlp_transport_certificate));
        }
        if let Some(auth_public_key) = server_args.auth_public_key.clone() {
            builder
                .with_auth_public_key(Some(auth_public_key))
                .map_err(io::Error::other)?;
        }
        if let Some(public_dir) = server_args.public_dir.clone() {
            builder.with_public_dir(Some(public_dir));
        }
        if let Some(base_path) = server_args.base_path.clone() {
            builder.with_base_path(Some(base_path));
        }
        if let Some(plugin_order) = server_args.plugin_order.clone() {
            builder.with_plugin_order(plugin_order);
        }
        if let Some(require_auth_for_reads) = server_args.require_auth_for_reads {
            builder.with_require_auth_for_reads(require_auth_for_reads);
        }
        if let Some(heavy_query_limit) = server_args.heavy_query_limit {
            builder.with_heavy_query_limit(Some(heavy_query_limit));
        }
        if let Some(exclusive_writes) = server_args.exclusive_writes {
            builder.with_exclusive_writes(exclusive_writes);
        }
        if let Some(disable_batching) = server_args.disable_batching {
            builder.with_disable_batching(disable_batching);
        }
        if let Some(max_batch_size) = server_args.max_batch_size {
            builder.with_max_batch_size(Some(max_batch_size));
        }
        if let Some(disable_lists) = server_args.disable_lists {
            builder.with_disable_lists(disable_lists);
        }
        if let Some(max_page_size) = server_args.max_page_size {
            builder.with_max_page_size(Some(max_page_size));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_sparql_query_length) = server_args.max_sparql_query_length {
            builder.with_max_sparql_query_length(Some(max_sparql_query_length));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_sparql_triple_patterns) = server_args.max_sparql_triple_patterns {
            builder.with_max_sparql_triple_patterns(Some(max_sparql_triple_patterns));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_sparql_result_bytes) = server_args.max_sparql_result_bytes {
            builder.with_max_sparql_result_bytes(Some(max_sparql_result_bytes));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_sparql_query_ms) = server_args.max_sparql_query_ms {
            builder.with_max_sparql_query_ms(Some(max_sparql_query_ms));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_shacl_shapes_length) = server_args.max_shacl_shapes_length {
            builder.with_max_shacl_shapes_length(Some(max_shacl_shapes_length));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_shacl_results) = server_args.max_shacl_results {
            builder.with_max_shacl_results(Some(max_shacl_results));
        }
        #[cfg(feature = "rdf")]
        if let Some(max_shacl_validation_ms) = server_args.max_shacl_validation_ms {
            builder.with_max_shacl_validation_ms(Some(max_shacl_validation_ms));
        }
        if let Some(max_query_depth) = server_args.max_query_depth {
            builder.with_max_query_depth(Some(max_query_depth));
        }
        if let Some(max_query_complexity) = server_args.max_query_complexity {
            builder.with_max_query_complexity(Some(max_query_complexity));
        }
        if let Some(max_recursive_depth) = server_args.max_recursive_depth {
            builder.with_max_recursive_depth(Some(max_recursive_depth));
        }
        if let Some(max_directives_per_field) = server_args.max_directives_per_field {
            builder.with_max_directives_per_field(Some(max_directives_per_field));
        }
        if let Some(disable_introspection) = server_args.disable_introspection {
            builder.with_disable_introspection(disable_introspection);
        }
        #[cfg(feature = "rdf")]
        if let Some(disable_rdf) = server_args.disable_rdf {
            builder.with_disable_rdf(disable_rdf);
        }
        #[cfg(feature = "rdf")]
        if let Some(disable_sparql_endpoint) = server_args.disable_sparql_endpoint {
            builder.with_disable_sparql_endpoint(disable_sparql_endpoint);
        }
        #[cfg(feature = "rdf")]
        if let Some(disable_shacl) = server_args.disable_shacl {
            builder.with_disable_shacl(disable_shacl);
        }
        #[cfg(feature = "rdf")]
        if let Some(rdf_chunk_rows) = server_args.rdf_chunk_rows {
            builder.with_rdf_chunk_rows(Some(rdf_chunk_rows));
        }
        Ok(builder)
    }

    pub fn update_from_json(&mut self, value: serde_json::Value) -> Result<&mut Self, ServerError> {
        let map = value
            .as_object()
            .ok_or_else(|| ConfigError::Message(format!("Invalid config: {value}")))?;

        for (path, value) in map {
            // An non-built-in key potentially represents a server extension, whose settings sit at
            // the top level alongside the built-ins. If the key is not registered as a known
            // extension, it throws an error.
            let field = match AppConfigFieldName::by_name(path) {
                None => {
                    // A name that is not a known field is checked against the registered extensions
                    self.config.extensions.update_from_json(path, value)?;
                    continue;
                }
                Some(field) => field,
            };

            match field {
                AppConfigFieldName::Logging => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid logging config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match LoggingConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            LoggingConfigFieldName::LogLevel => {
                                self.with_log_level(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Cache => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid cache config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match CacheConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            CacheConfigFieldName::Capacity => {
                                self.with_cache_capacity(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            CacheConfigFieldName::MaxFlushWaitMs => {
                                self.with_cache_max_flush_wait_ms(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            CacheConfigFieldName::ReadOnly => {
                                self.with_cache_read_only(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            CacheConfigFieldName::ReadOnlyGraphs => {
                                self.with_cache_read_only_graphs(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Tracing => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid tracing config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match TracingConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            TracingConfigFieldName::Enabled => {
                                self.with_tracing(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::Level => {
                                self.with_tracing_level(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::AgentHost => {
                                self.with_otlp_agent_host(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::ServiceName => {
                                self.with_otlp_tracing_service_name(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::TransportProtocol => {
                                self.with_otlp_transport_protocol(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::TransportHeaders => {
                                self.with_otlp_transport_headers(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            TracingConfigFieldName::TransportCertificate => {
                                self.with_otlp_transport_certificate(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Auth => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid auth config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match AuthConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            AuthConfigFieldName::PublicKey => {
                                self.with_auth_public_key(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                )?;
                            }
                            AuthConfigFieldName::RequireAuthForReads => {
                                self.with_require_auth_for_reads(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            AuthConfigFieldName::Audience => {
                                self.with_auth_audience(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            AuthConfigFieldName::Issuer => {
                                self.with_auth_issuer(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            AuthConfigFieldName::RoleClaim => {
                                self.with_auth_role_claim(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Concurrency => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid concurrency config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match ConcurrencyConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            ConcurrencyConfigFieldName::HeavyQueryLimit => {
                                self.with_heavy_query_limit(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::ExclusiveWrites => {
                                self.with_exclusive_writes(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::DisableBatching => {
                                self.with_disable_batching(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::MaxBatchSize => {
                                self.with_max_batch_size(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::DisableLists => {
                                self.with_disable_lists(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::MaxConcurrentLoads => {
                                self.with_max_concurrent_loads(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::CachingThreads => {
                                self.with_caching_threads(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::MaxConcurrentCompute => {
                                self.with_max_concurrent_compute(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::ComputeStackSize => {
                                self.with_compute_stack_size(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            ConcurrencyConfigFieldName::MaxPageSize => {
                                self.with_max_page_size(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxSparqlQueryLength => {
                                self.with_max_sparql_query_length(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxSparqlTriplePatterns => {
                                self.with_max_sparql_triple_patterns(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxSparqlResultBytes => {
                                self.with_max_sparql_result_bytes(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxSparqlQueryMs => {
                                self.with_max_sparql_query_ms(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxShaclShapesLength => {
                                self.with_max_shacl_shapes_length(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxShaclResults => {
                                self.with_max_shacl_results(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            ConcurrencyConfigFieldName::MaxShaclValidationMs => {
                                self.with_max_shacl_validation_ms(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Schema => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid schema config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match SchemaConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            SchemaConfigFieldName::MaxQueryDepth => {
                                self.with_max_query_depth(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            SchemaConfigFieldName::MaxQueryComplexity => {
                                self.with_max_query_complexity(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            SchemaConfigFieldName::MaxRecursiveDepth => {
                                self.with_max_recursive_depth(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            SchemaConfigFieldName::MaxDirectivesPerField => {
                                self.with_max_directives_per_field(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            SchemaConfigFieldName::DisableIntrospection => {
                                self.with_disable_introspection(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            SchemaConfigFieldName::DisableUi => {
                                self.with_disable_ui(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            SchemaConfigFieldName::DisableRdf => {
                                self.with_disable_rdf(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            SchemaConfigFieldName::DisableSparqlEndpoint => {
                                self.with_disable_sparql_endpoint(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                            #[cfg(feature = "rdf")]
                            SchemaConfigFieldName::DisableShacl => {
                                self.with_disable_shacl(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::Parquet => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid parquet config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match ParquetConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            ParquetConfigFieldName::AllowedPaths => {
                                self.with_allowed_parquet_paths(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                #[cfg(feature = "rdf")]
                AppConfigFieldName::Rdf => {
                    let map = value.as_object().ok_or_else(|| {
                        ConfigError::Message(format!("Invalid rdf config: {value}"))
                    })?;
                    for (sub_path, value) in map {
                        match RdfConfigFieldName::by_name(sub_path)
                            .ok_or_else(|| invalid_path([path, sub_path]))?
                        {
                            RdfConfigFieldName::ChunkRows => {
                                self.with_rdf_chunk_rows(
                                    Deserialize::deserialize(value)
                                        .map_err(|e| invalid_value([path, sub_path], e))?,
                                );
                            }
                        }
                    }
                }
                AppConfigFieldName::PublicDir => {
                    self.with_public_dir(
                        Deserialize::deserialize(value).map_err(|e| invalid_value([path], e))?,
                    );
                }
                AppConfigFieldName::BasePath => {
                    self.with_base_path(
                        Deserialize::deserialize(value).map_err(|e| invalid_value([path], e))?,
                    );
                }
                AppConfigFieldName::PluginOrder => {
                    self.with_plugin_order(
                        Deserialize::deserialize(value).map_err(|e| invalid_value([path], e))?,
                    );
                }
            }
        }

        Ok(self)
    }

    pub fn load_from_path(
        &mut self,
        config_path: impl AsRef<Path>,
    ) -> Result<&mut Self, ServerError> {
        let settings = Config::builder()
            .add_source(File::from(config_path.as_ref()))
            .build()?;
        let value = serde_json::Value::deserialize(settings)?;
        self.update_from_json(value)
    }

    pub fn with_log_level(&mut self, log_level: String) -> &mut Self {
        self.config.logging.log_level = log_level;
        self
    }

    pub fn with_tracing(&mut self, tracing: bool) -> &mut Self {
        self.config.tracing.enabled = tracing;
        self
    }

    pub fn with_tracing_level(&mut self, tracing_level: TracingLevel) -> &mut Self {
        self.config.tracing.level = tracing_level;
        self
    }

    pub fn with_otlp_agent_host(&mut self, otlp_agent_host: Option<String>) -> &mut Self {
        self.config.tracing.agent_host = otlp_agent_host;
        self
    }

    pub fn with_otlp_tracing_service_name(
        &mut self,
        otlp_tracing_service_name: String,
    ) -> &mut Self {
        self.config.tracing.service_name = otlp_tracing_service_name;
        self
    }

    pub fn with_otlp_transport_protocol(&mut self, otlp_protocol: TracingProtocol) -> &mut Self {
        self.config.tracing.transport_protocol = otlp_protocol;
        self
    }

    pub fn with_otlp_transport_headers(&mut self, headers: HashMap<String, String>) -> &mut Self {
        self.config.tracing.transport_headers = headers;
        self
    }

    pub fn with_otlp_transport_certificate(&mut self, certificte: Option<PathBuf>) -> &mut Self {
        self.config.tracing.transport_certificate = certificte;
        self
    }

    pub fn with_cache_capacity(&mut self, cache_capacity: u64) -> &mut Self {
        self.config.cache.capacity = cache_capacity;
        self
    }

    pub fn with_cache_max_flush_wait_ms(&mut self, max_flush_wait_ms: Option<u64>) -> &mut Self {
        self.config.cache.max_flush_wait_ms = max_flush_wait_ms;
        self
    }

    pub fn with_cache_read_only(&mut self, read_only: bool) -> &mut Self {
        self.config.cache.read_only = read_only;
        self
    }

    pub fn with_cache_read_only_graphs(
        &mut self,
        read_only_graphs: Option<Vec<String>>,
    ) -> &mut Self {
        self.config.cache.read_only_graphs = read_only_graphs;
        self
    }

    pub fn with_auth_public_key(
        &mut self,
        public_key: Option<String>,
    ) -> Result<&mut Self, PublicKeyError> {
        if let Some(public_key) = public_key {
            self.config.auth.public_key = Some(public_key.try_into()?);
        }
        Ok(self)
    }

    pub fn with_require_auth_for_reads(&mut self, require_auth_for_reads: bool) -> &mut Self {
        self.config.auth.require_auth_for_reads = require_auth_for_reads;
        self
    }

    pub fn with_auth_audience(&mut self, audience: Option<String>) -> &mut Self {
        self.config.auth.audience = audience;
        self
    }

    pub fn with_auth_issuer(&mut self, issuer: Option<String>) -> &mut Self {
        self.config.auth.issuer = issuer;
        self
    }

    pub fn with_auth_role_claim(&mut self, role_claim: Option<String>) -> &mut Self {
        self.config.auth.role_claim = role_claim;
        self
    }

    pub fn with_heavy_query_limit(&mut self, heavy_query_limit: Option<usize>) -> &mut Self {
        self.config.concurrency.heavy_query_limit = heavy_query_limit;
        self
    }

    pub fn with_exclusive_writes(&mut self, exclusive_writes: bool) -> &mut Self {
        self.config.concurrency.exclusive_writes = exclusive_writes;
        self
    }

    pub fn with_disable_batching(&mut self, disable_batching: bool) -> &mut Self {
        self.config.concurrency.disable_batching = disable_batching;
        self
    }

    pub fn with_max_batch_size(&mut self, max_batch_size: Option<usize>) -> &mut Self {
        self.config.concurrency.max_batch_size = max_batch_size;
        self
    }

    pub fn with_disable_lists(&mut self, disable_lists: bool) -> &mut Self {
        self.config.concurrency.disable_lists = disable_lists;
        self
    }

    pub fn with_max_page_size(&mut self, max_page_size: Option<usize>) -> &mut Self {
        self.config.concurrency.max_page_size = max_page_size;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_sparql_query_length(
        &mut self,
        max_sparql_query_length: Option<usize>,
    ) -> &mut Self {
        self.config.concurrency.max_sparql_query_length = max_sparql_query_length;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_sparql_triple_patterns(
        &mut self,
        max_sparql_triple_patterns: Option<usize>,
    ) -> &mut Self {
        self.config.concurrency.max_sparql_triple_patterns = max_sparql_triple_patterns;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_sparql_result_bytes(
        &mut self,
        max_sparql_result_bytes: Option<usize>,
    ) -> &mut Self {
        self.config.concurrency.max_sparql_result_bytes = max_sparql_result_bytes;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_sparql_query_ms(&mut self, max_sparql_query_ms: Option<u64>) -> &mut Self {
        self.config.concurrency.max_sparql_query_ms = max_sparql_query_ms;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_shacl_shapes_length(
        &mut self,
        max_shacl_shapes_length: Option<usize>,
    ) -> &mut Self {
        self.config.concurrency.max_shacl_shapes_length = max_shacl_shapes_length;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_shacl_results(&mut self, max_shacl_results: Option<usize>) -> &mut Self {
        self.config.concurrency.max_shacl_results = max_shacl_results;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_max_shacl_validation_ms(
        &mut self,
        max_shacl_validation_ms: Option<u64>,
    ) -> &mut Self {
        self.config.concurrency.max_shacl_validation_ms = max_shacl_validation_ms;
        self
    }

    pub fn with_max_concurrent_loads(&mut self, max_concurrent_loads: Option<usize>) -> &mut Self {
        self.config.concurrency.max_concurrent_loads = max_concurrent_loads;
        self
    }

    pub fn with_caching_threads(&mut self, caching_threads: Option<usize>) -> &mut Self {
        self.config.concurrency.caching_threads = caching_threads;
        self
    }

    pub fn with_max_concurrent_compute(
        &mut self,
        max_concurrent_compute: Option<usize>,
    ) -> &mut Self {
        self.config.concurrency.max_concurrent_compute = max_concurrent_compute;
        self
    }

    pub fn with_compute_stack_size(&mut self, compute_stack_size: Option<usize>) -> &mut Self {
        self.config.concurrency.compute_stack_size = compute_stack_size;
        self
    }

    pub fn with_max_query_depth(&mut self, max_query_depth: Option<usize>) -> &mut Self {
        self.config.schema.max_query_depth = max_query_depth;
        self
    }

    pub fn with_max_query_complexity(&mut self, max_query_complexity: Option<usize>) -> &mut Self {
        self.config.schema.max_query_complexity = max_query_complexity;
        self
    }

    pub fn with_max_recursive_depth(&mut self, max_recursive_depth: Option<usize>) -> &mut Self {
        self.config.schema.max_recursive_depth = max_recursive_depth;
        self
    }

    pub fn with_max_directives_per_field(
        &mut self,
        max_directives_per_field: Option<usize>,
    ) -> &mut Self {
        self.config.schema.max_directives_per_field = max_directives_per_field;
        self
    }

    pub fn with_disable_introspection(&mut self, disable_introspection: bool) -> &mut Self {
        self.config.schema.disable_introspection = disable_introspection;
        self
    }

    pub fn with_disable_ui(&mut self, disable_ui: bool) -> &mut Self {
        self.config.schema.disable_ui = disable_ui;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_disable_rdf(&mut self, disable_rdf: bool) -> &mut Self {
        self.config.schema.disable_rdf = disable_rdf;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_disable_sparql_endpoint(&mut self, disable_sparql_endpoint: bool) -> &mut Self {
        self.config.schema.disable_sparql_endpoint = disable_sparql_endpoint;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_disable_shacl(&mut self, disable_shacl: bool) -> &mut Self {
        self.config.schema.disable_shacl = disable_shacl;
        self
    }

    pub fn with_allowed_parquet_paths(&mut self, allowed_paths: Vec<PathBuf>) -> &mut Self {
        self.config.parquet.allowed_paths = allowed_paths;
        self
    }

    #[cfg(feature = "rdf")]
    pub fn with_rdf_chunk_rows(&mut self, chunk_rows: Option<usize>) -> &mut Self {
        self.config.rdf.chunk_rows = chunk_rows;
        self
    }

    pub fn with_public_dir(&mut self, public_dir: Option<PathBuf>) -> &mut Self {
        self.config.public_dir = public_dir;
        self
    }

    pub fn with_base_path(&mut self, base_path: Option<String>) -> &mut Self {
        self.config.base_path = base_path;
        self
    }

    pub fn with_plugin_order(&mut self, plugin_order: Vec<String>) -> &mut Self {
        self.config.plugin_order = plugin_order;
        self
    }

    pub fn with_extension(&mut self, extension: impl ServerExtensionImpl) -> &mut Self {
        self.with_boxed_extension(Box::new(extension))
    }

    pub fn with_boxed_extension(&mut self, extension: BoxedExtension) -> &mut Self {
        self.config.extensions.push_boxed(extension);
        self
    }

    pub fn build(&mut self) -> AppConfig {
        self.config.clone()
    }
}
