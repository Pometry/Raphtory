use parking_lot::Mutex;
use tracing::{level_filters::LevelFilter, Subscriber};
use tracing_log::{AsLog, LogTracer};
use tracing_subscriber::{fmt, fmt::format::FmtSpan, layer::SubscriberExt, EnvFilter, Registry};

/// Who holds the process-wide log subscriber, as `install_global_logger` found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GlobalLogger {
    /// This call installed it.
    Installed,
    /// An earlier Raphtory install holds it, with this log level.
    Raphtory { log_level: String },
    /// Code outside Raphtory installed it.
    Foreign,
}

/// The log level of the subscriber Raphtory installed, once it has.
static RAPHTORY_LOGGER: Mutex<Option<String>> = Mutex::new(None);

/// Install `subscriber`, built for `log_level`, as the process-wide log subscriber, unless the
/// process already has one; a process has one, set once. Says who holds it after the call.
pub fn install_global_logger(
    log_level: &str,
    subscriber: impl Subscriber + Send + Sync + 'static,
) -> GlobalLogger {
    let mut installed = RAPHTORY_LOGGER.lock();
    if let Some(log_level) = installed.as_ref() {
        return GlobalLogger::Raphtory {
            log_level: log_level.clone(),
        };
    }
    if tracing::subscriber::set_global_default(subscriber).is_err() {
        return GlobalLogger::Foreign;
    }
    // as tracing-subscriber's `try_init` does; a `log` logger set elsewhere keeps its place
    let _ = LogTracer::builder()
        .with_max_level(LevelFilter::current().as_log())
        .init();
    *installed = Some(log_level.to_owned());
    GlobalLogger::Installed
}

pub fn get_log_env(log_level: String) -> EnvFilter {
    EnvFilter::new(format!(
        // opentelemetry_otlp and tonic are added so we can get debug logs when there are problems
        // with the tracing collector.
        "pometry-storage={},pometry-storage-private={},raphtory={},raphtory-api={},raphtory-benchmark={},raphtory-graphql={},opentelemetry_otlp={},tonic={}",
        log_level, log_level, log_level, log_level, log_level, log_level, log_level, log_level
    ))
}

pub fn init_global_logger(log_level: String) {
    let registry = Registry::default()
        .with(get_log_env(log_level.clone()))
        .with(fmt::layer().pretty().with_span_events(FmtSpan::NONE));
    install_global_logger(&log_level, registry);
}

pub fn global_error_logger() {
    init_global_logger("ERROR".to_string())
}

pub fn global_warn_logger() {
    init_global_logger("WARN".to_string())
}

pub fn global_info_logger() {
    init_global_logger("INFO".to_string())
}

pub fn global_debug_logger() {
    init_global_logger("DEBUG".to_string())
}

pub fn global_trace_logger() {
    init_global_logger("TRACE".to_string())
}

pub fn sysout_debug() {
    let subscriber = tracing_subscriber::fmt::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .with_span_events(FmtSpan::ENTER | FmtSpan::CLOSE)
        .finish();
    install_global_logger("sysout_debug", subscriber);
}
