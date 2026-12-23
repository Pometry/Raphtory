use parking_lot::{Mutex, RwLock};
use tracing::{
    callsite::rebuild_interest_cache,
    level_filters::LevelFilter,
    span::{Attributes, Id, Record},
    subscriber::Interest,
    Level, Metadata, Subscriber,
};
use tracing_log::{AsLog, LogTracer};
use tracing_subscriber::{
    fmt,
    fmt::format::FmtSpan,
    layer::{Context, Identity, Layered, SubscriberExt},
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

/// The log sources added with layers: the owner of the layers, a target prefix and its level.
static ADDED_SOURCES: RwLock<Vec<(u64, String, Level)>> = RwLock::new(Vec::new());

fn added_level(target: &str) -> Option<Level> {
    let sources = ADDED_SOURCES.read();
    let matching = sources
        .iter()
        .filter(|(_, source, _)| target.starts_with(source.as_str()));
    matching.map(|(_, _, level)| *level).max()
}

/// A filter by log source that also lets through the sources added with log layers.
pub struct SourceFilter(pub EnvFilter);

impl SourceFilter {
    fn added(metadata: &Metadata<'_>) -> bool {
        added_level(metadata.target()).is_some_and(|level| *metadata.level() <= level)
    }
}

impl<S: Subscriber> Layer<S> for SourceFilter {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        match Self::added(metadata) {
            true => Interest::always(),
            false => Layer::<S>::register_callsite(&self.0, metadata),
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>, ctx: Context<'_, S>) -> bool {
        Self::added(metadata) || self.0.enabled(metadata, ctx)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        let added = ADDED_SOURCES
            .read()
            .iter()
            .map(|(_, _, level)| *level)
            .max();
        let own = Layer::<S>::max_level_hint(&self.0)?;
        Some(added.map_or(own, |added| own.max(LevelFilter::from_level(added))))
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        self.0.on_new_span(attrs, id, ctx)
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.0.on_record(id, values, ctx)
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.0.on_enter(id, ctx)
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.0.on_exit(id, ctx)
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.0.on_close(id, ctx)
    }
}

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
/// Until they are taken off, a [`SourceFilter`] also lets through each of `sources`: events
/// whose target starts with the name, at the level or above.
pub fn add_global_log_layers(
    layers: Vec<LogLayer>,
    sources: Vec<(String, Level)>,
) -> Result<AddedLogLayers, Vec<LogLayer>> {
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
    let sources = sources
        .into_iter()
        .map(|(source, level)| (owner, source, level));
    ADDED_SOURCES.write().extend(sources);
    rebuild_interest_cache();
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
        ADDED_SOURCES
            .write()
            .retain(|(owner, _, _)| *owner != self.0);
        rebuild_interest_cache();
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
        base.with(SourceFilter(get_log_env(log_level.clone())))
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
