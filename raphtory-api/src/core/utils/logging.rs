use parking_lot::Mutex;
use tracing::{level_filters::LevelFilter, Subscriber};
use tracing_log::{AsLog, LogTracer};
use tracing_subscriber::{
    fmt,
    fmt::format::FmtSpan,
    layer::{Identity, Layered, SubscriberExt},
    reload, EnvFilter, Layer, Registry,
};

/// A layer that can be added to the subscriber Raphtory installed.
pub type LogLayer = Box<dyn Layer<Registry> + Send + Sync>;

/// What `install_global_logger` hands out to build the process-wide log subscriber on.
pub type LoggerBase = Layered<reload::Layer<Vec<LogLayer>, Registry>, Registry>;

/// Who holds the process-wide log subscriber, as `install_global_logger` found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GlobalLogger {
    /// This call installed it.
    Installed,
    /// An earlier Raphtory install holds it, with this log level if it filters by one.
    Raphtory { log_level: Option<String> },
    /// Code outside Raphtory installed it.
    Foreign,
}

struct Installed {
    log_level: Option<String>,
    layers: reload::Handle<Vec<LogLayer>, Registry>,
    // one per layer in `layers`, in the same order
    owners: Vec<u64>,
    next_owner: u64,
}

static RAPHTORY_LOGGER: Mutex<Option<Installed>> = Mutex::new(None);

/// Installs the subscriber `build` makes as the process-wide log subscriber unless one exists.
pub fn install_global_logger<S: Subscriber + Send + Sync + 'static>(
    log_level: Option<&str>,
    build: impl FnOnce(LoggerBase) -> S,
) -> GlobalLogger {
    let mut installed = RAPHTORY_LOGGER.lock();
    if let Some(installed) = installed.as_ref() {
        return GlobalLogger::Raphtory {
            log_level: installed.log_level.clone(),
        };
    }
    // an empty list of layers would turn every log off
    let inert: LogLayer = Box::new(Identity::new());
    let (added, layers) = reload::Layer::new(vec![inert]);
    let subscriber = build(Registry::default().with(added));
    if tracing::subscriber::set_global_default(subscriber).is_err() {
        return GlobalLogger::Foreign;
    }
    // as tracing-subscriber's `try_init` does; a `log` logger set elsewhere keeps its place
    let _ = LogTracer::builder()
        .with_max_level(LevelFilter::current().as_log())
        .init();
    *installed = Some(Installed {
        log_level: log_level.map(str::to_owned),
        layers,
        owners: vec![0],
        next_owner: 1,
    });
    GlobalLogger::Installed
}

/// Layers added to the subscriber Raphtory installed, taken off it again when this is dropped.
#[derive(Debug)]
pub struct AddedLogLayers(u64);

/// Adds `layers` to the subscriber Raphtory installed, or gives them back if it installed none.
pub fn add_global_log_layers(layers: Vec<LogLayer>) -> Result<AddedLogLayers, Vec<LogLayer>> {
    let mut installed = RAPHTORY_LOGGER.lock();
    let Some(installed) = installed.as_mut() else {
        return Err(layers);
    };
    let owner = installed.next_owner;
    let count = layers.len();
    let mut layers = Some(layers);
    let added = (installed.layers).modify(|all| all.extend(layers.take().into_iter().flatten()));
    if added.is_err() {
        return Err(layers.unwrap_or_default());
    }
    installed.next_owner += 1;
    installed.owners.extend(std::iter::repeat_n(owner, count));
    Ok(AddedLogLayers(owner))
}

impl Drop for AddedLogLayers {
    fn drop(&mut self) {
        let mut removed = Vec::new();
        if let Some(installed) = RAPHTORY_LOGGER.lock().as_mut() {
            let owners = &mut installed.owners;
            let _ = installed.layers.modify(|all| {
                for index in (0..owners.len()).rev() {
                    if owners[index] == self.0 {
                        owners.remove(index);
                        removed.push(all.remove(index));
                    }
                }
            });
        }
        // dropped here, outside the locks, as a layer may log when it is dropped
        drop(removed);
    }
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
    install_global_logger(Some(&log_level), |base| {
        base.with(get_log_env(log_level.clone()))
            .with(fmt::layer().pretty().with_span_events(FmtSpan::NONE))
    });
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
    let events = fmt::layer()
        .with_target(false)
        .with_span_events(FmtSpan::ENTER | FmtSpan::CLOSE);
    install_global_logger(None, |base| base.with(LevelFilter::DEBUG).with(events));
}
