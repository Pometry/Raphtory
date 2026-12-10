// Path validation errors are large (~136 bytes) but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    auth_policy::{
        AuthorizationPolicy, DynGraphWithFolder, GraphPermission, GraphPin,
        MaybeCachedFilteredRead, MutationNotifier, PermissionLevel,
    },
    cache::GraphCache,
    config::{app_config::AppConfig, cache_config::CacheConfig},
    graph::{GraphWithVectors, PluginData},
    model::{
        graph::{
            filter_expr_input::GqlFilter,
            filtering::{GraphAccessFilter, HiddenKeys},
            namespace::Namespace,
            namespaced_item::NamespacedItem,
            GqlGraphType,
        },
        stage::StagedGraph,
    },
    paths::{
        canonical_path, get_relative_path, mark_dirty, validate_path_for_namespace_create,
        ExistingGraphFolder,
        InternalPathValidationError, PathValidationError, UnlockedGraphFolder, ValidGraphPaths,
        ValidPath, ValidWriteableGraphFolder,
    },
    rayon::{blocking_compute, blocking_flush, blocking_io},
    versions, GQLError,
};
use async_graphql::Context;
use raphtory::{
    db::{
        api::{
            storage::storage::Args,
            view::{
                internal::InternalStorageOps, DynamicGraph, Filter, GraphViewOps, IntoDynamic,
                MaterializedGraph,
            },
        },
        graph::views::property_redacted_graph::PropertyRedaction,
    },
    errors::GraphError,
    prelude::AdditionOps,
};
use raphtory_api::core::storage::graph_folder::{GraphFolder, GraphFolderError, GraphPaths};
use raphtory_storage::{core_ops::CoreGraphOps, stage::StageError};
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    convert::Infallible,
    fmt::{self, Debug, Formatter},
    fs, io,
    io::{Read, Seek},
    path::{Component, Path, PathBuf},
    sync::{Arc, OnceLock},
};
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tracing::error;
use walkdir::WalkDir;

#[cfg(test)]
mod claim_tests;
#[cfg(test)]
mod pause;
#[cfg(test)]
mod plain_tests;
#[cfg(test)]
mod race_tests;
#[cfg(test)]
mod swap_tests;
#[cfg(test)]
use pause::Gap;

use crate::permissions::{refine, require_at_least_read, require_graph_write, PermissionError};
#[cfg(feature = "vectors")]
use {
    crate::{error_chain, model::graph::vectorised_graph::GqlVectorisedGraph},
    raphtory_vectors::{
        cache::CachedEmbeddingModel, storage::LazyDiskVectorCache, template::DocumentTemplate,
        vectorisable::Vectorisable, vectorised_graph::VectorisedGraph,
    },
    std::sync::atomic::{self, AtomicBool},
};

#[derive(thiserror::Error, Debug)]
pub enum ParquetPathError {
    #[error("Path {0:?} does not exist or could not be resolved")]
    Unresolvable(PathBuf),
    #[error("Path {0:?} is not allowed: paths within the working directory are not permitted")]
    WithinWorkDir(PathBuf),
    #[error("Path {0:?} is not in the list of allowed paths")]
    NotAllowed(PathBuf),
}

#[derive(thiserror::Error, Debug)]
pub enum MutationErrorInner {
    #[error(transparent)]
    GraphError(#[from] GraphError),
    #[error(transparent)]
    IO(#[from] io::Error),
    #[error(transparent)]
    InvalidInternal(#[from] InternalPathValidationError),
    #[error("Cache operation failed, simultaneous mutation occurred")]
    CacheReplacementError,
}

#[derive(thiserror::Error, Debug)]
pub enum InsertionError {
    #[error("Failed to insert graph {graph}: {error}")]
    Insertion {
        graph: String,
        error: MutationErrorInner,
    },
    #[error(transparent)]
    PathValidation(#[from] PathValidationError),
    #[error("Failed to insert graph {graph}: {error}")]
    GraphError { graph: String, error: GraphError },
    #[error(transparent)]
    Compute(#[from] crate::rayon::ComputeError),
}

impl InsertionError {
    pub fn from_inner(graph: &str, error: MutationErrorInner) -> Self {
        InsertionError::Insertion {
            graph: graph.to_string(),
            error,
        }
    }

    pub fn from_graph_err(graph: &str, error: GraphError) -> Self {
        InsertionError::GraphError {
            graph: graph.to_string(),
            error,
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum DeletionError {
    #[error("Failed to delete graph {graph}: {error}")]
    Insertion {
        graph: String,
        error: MutationErrorInner,
    },
    #[error(transparent)]
    PathValidation(#[from] PathValidationError),
}

impl DeletionError {
    fn from_inner(graph: &str, error: MutationErrorInner) -> Self {
        DeletionError::Insertion {
            graph: graph.to_string(),
            error,
        }
    }
}

/// Which graphs are served read-only.
#[derive(Debug, Clone)]
pub(crate) enum ReadOnlyGraphs {
    None,
    All,
    Only(HashSet<String>),
}

impl ReadOnlyGraphs {
    fn from_config(cache_configs: &CacheConfig) -> Self {
        match &cache_configs.read_only_graphs {
            Some(graphs) => Self::Only(
                graphs
                    .iter()
                    .map(|path| path.trim_matches('/').to_string())
                    .collect(),
            ),
            None if cache_configs.read_only => Self::All,
            None => Self::None,
        }
    }

    pub(crate) fn is_read_only(&self, path: &str) -> bool {
        match self {
            Self::None => false,
            Self::All => true,
            Self::Only(graphs) => graphs.contains(path),
        }
    }
}

/// Picks the version of the next data folder of the graph whose root folder it is given.
pub type VersionPicker = Box<dyn Fn(&Path) -> io::Result<u32> + Send + Sync>;

/// What a request is about to do to a graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphWrite {
    /// Add or change nodes, edges or properties.
    Update,
    /// Any other write: flush, export, stage, create, replace, move, delete, change the active version.
    Other,
}

/// Why a write gate turned a write away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteRefused {
    /// This server does not take the write now.
    Elsewhere,
    /// This kind of write is not available for this graph.
    Unsupported,
}

type WriteGate = Box<dyn Fn(&str, GraphWrite) -> Result<(), WriteRefused> + Send + Sync>;

/// What readers of a graph get instead of its active version, as a server extension decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadHold {
    /// Readers that name no version get this finished version.
    At(u32),
    /// The graph reads as if it did not exist.
    Hidden,
}

type ReadHoldFn = Box<dyn Fn(&str, u32) -> Option<ReadHold> + Send + Sync>;

type OverwriteKeepFn = Box<dyn Fn(&str) -> io::Result<Option<u32>> + Send + Sync>;

type LiveVersionFn = Box<dyn Fn(&str) -> Option<u64> + Send + Sync>;

/// The server working directory.
pub struct WorkDir {
    /// Path to the working directory.
    path: PathBuf,
    /// Lock for filesystem operations.
    lock: Arc<RwLock<()>>,
    version_picker: OnceLock<VersionPicker>,
    write_gate: OnceLock<WriteGate>,
    read_hold: OnceLock<ReadHoldFn>,
    overwrite_keep: OnceLock<OverwriteKeepFn>,
    live_version: OnceLock<LiveVersionFn>,
}

/// "g/", "g/." and "ns//h" open the same folders as "g" and "ns/h": hooks see one name.
pub(crate) fn graph_name(path: &str) -> String {
    let names = Path::new(path).components().filter_map(|c| match c {
        Component::Normal(name) => name.to_str(),
        _ => None,
    });
    names.collect::<Vec<_>>().join("/")
}

impl Debug for WorkDir {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.path.fmt(f)
    }
}

impl WorkDir {
    fn new(path: impl Into<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            path: path.into(),
            lock: Arc::new(RwLock::new(())),
            version_picker: OnceLock::new(),
            write_gate: OnceLock::new(),
            read_hold: OnceLock::new(),
            overwrite_keep: OnceLock::new(),
            live_version: OnceLock::new(),
        })
    }

    /// Lets `picker` number every new data folder of a graph, instead of the highest number on
    /// disk plus one. A graph is not created, staged or overwritten when it fails. Set once.
    pub fn set_version_picker(
        &self,
        picker: impl Fn(&Path) -> io::Result<u32> + Send + Sync + 'static,
    ) {
        let _ = self.version_picker.set(Box::new(picker));
    }

    /// Asks `gate` before every write to a graph, after the permission check. Set once.
    pub fn set_write_gate(
        &self,
        gate: impl Fn(&str, GraphWrite) -> Result<(), WriteRefused> + Send + Sync + 'static,
    ) {
        let _ = self.write_gate.set(Box::new(gate));
    }

    /// Lets `hold` answer, from a graph's path and active version, what its readers get. Writes,
    /// stages, swaps and deletes still act on the active version. Set once. When its answer for a
    /// graph changes, call [`AuthorizationPolicy::on_graph_mutated`]: filtered views are cached.
    pub fn set_read_hold(
        &self,
        hold: impl Fn(&str, u32) -> Option<ReadHold> + Send + Sync + 'static,
    ) {
        let _ = self.read_hold.set(Box::new(hold));
    }

    /// What readers of the graph at `path`, whose active version is `active`, get instead.
    pub(crate) fn hold(&self, path: &str, active: u32) -> Option<ReadHold> {
        let hold = self.read_hold.get()?;
        hold(&graph_name(path), active)
    }

    /// Asked when an overwrite of a graph starts, where an error refuses it, and again as it
    /// finishes: the version `keep` names then stays on disk, listed in replaced.json, until
    /// [`Data::resolve_replaced`]. Runs under the work dir write guard, so it must not take that
    /// lock. Set once.
    pub fn set_overwrite_keep(
        &self,
        keep: impl Fn(&str) -> io::Result<Option<u32>> + Send + Sync + 'static,
    ) {
        let _ = self.overwrite_keep.set(Box::new(keep));
    }

    /// Gives the version of a graph that takes live writes, reported in `extensions.versions` and
    /// compared with `minVersion` in place of its folder's number when higher. Set once.
    pub fn set_live_version(&self, f: impl Fn(&str) -> Option<u64> + Send + Sync + 'static) {
        let _ = self.live_version.set(Box::new(f));
    }

    /// The live version of the graph at `path`, if its hook gives one.
    pub(crate) fn live_version(&self, path: &str) -> Option<u64> {
        let live = self.live_version.get()?;
        live(&graph_name(path))
    }

    /// The version an overwrite of the graph at `path` keeps, if any.
    pub(crate) fn overwrite_keeps(&self, path: &str) -> Result<Option<u32>, GraphFolderError> {
        match self.overwrite_keep.get() {
            Some(keep) => Ok(keep(&graph_name(path))?),
            None => Ok(None),
        }
    }

    /// Numbers the next swap of the graph at `root` when a picker is set.
    pub(crate) fn pick_version(&self, root: &Path) -> Result<(), GraphFolderError> {
        if let Some(picker) = self.version_picker.get() {
            GraphFolder::from(root).swap_at(picker(root)?)?;
        }
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn read(self: &Arc<Self>) -> WorkDirReadGuard {
        WorkDirReadGuard {
            _guard: Arc::new(self.lock.clone().read_owned().await),
            dir: Arc::clone(self),
        }
    }

    pub async fn write(self: &Arc<Self>) -> WorkDirWriteGuard {
        WorkDirWriteGuard {
            _guard: Arc::new(self.lock.clone().write_owned().await),
            _stage: None,
            dir: Arc::clone(self),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkDirReadGuard {
    _guard: Arc<OwnedRwLockReadGuard<()>>,
    dir: Arc<WorkDir>,
}

impl WorkDirReadGuard {
    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn to_path_buf(&self) -> PathBuf {
        self.path().to_path_buf()
    }
}

#[derive(Debug, Clone)]
pub struct WorkDirWriteGuard {
    _guard: Arc<OwnedRwLockWriteGuard<()>>,
    /// Keeps a stage of the graph being replaced or deleted from starting under this guard.
    _stage: Option<Arc<StageClaim>>,
    pub(crate) dir: Arc<WorkDir>,
}

impl WorkDirWriteGuard {
    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn to_path_buf(&self) -> PathBuf {
        self.path().to_path_buf()
    }

    pub fn validate_path_for_insert(
        self,
        path: &str,
        overwrite: bool,
    ) -> Result<ValidWriteableGraphFolder, PathValidationError> {
        if overwrite {
            ValidWriteableGraphFolder::try_existing_or_new(self, path)
        } else {
            ValidWriteableGraphFolder::try_new(self, path)
        }
    }

    /// Removes what a create or delete that a crash interrupted left along `path`, as the next
    /// access to it would.
    pub fn clear_interrupted(&self, path: &str) -> Result<(), PathValidationError> {
        ValidPath::try_new(self.to_path_buf(), path).map(|_| ())
    }
}

#[derive(Debug, Clone)]
pub enum WorkDirGuard {
    Read(WorkDirReadGuard),
    Write(WorkDirWriteGuard),
}

impl From<WorkDirReadGuard> for WorkDirGuard {
    fn from(value: WorkDirReadGuard) -> Self {
        Self::Read(value)
    }
}

impl From<WorkDirWriteGuard> for WorkDirGuard {
    fn from(value: WorkDirWriteGuard) -> Self {
        Self::Write(value)
    }
}

impl PartialEq for WorkDirGuard {
    fn eq(&self, other: &Self) -> bool {
        self.path() == other.path()
    }
}

impl Eq for WorkDirGuard {}

#[allow(clippy::non_canonical_partial_ord_impl)]
impl PartialOrd for WorkDirGuard {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.path().partial_cmp(other.path())
    }
}

impl Ord for WorkDirGuard {
    fn cmp(&self, other: &Self) -> Ordering {
        self.path().cmp(other.path())
    }
}

impl WorkDirGuard {
    pub fn path(&self) -> &Path {
        match self {
            WorkDirGuard::Read(guard) => guard.path(),
            WorkDirGuard::Write(guard) => guard.path(),
        }
    }

    pub fn to_path_buf(&self) -> PathBuf {
        self.path().to_path_buf()
    }

    /// [`WorkDir::hold`] of the work dir this guard locks.
    pub(crate) fn hold(&self, path: &str, active: u32) -> Option<ReadHold> {
        match self {
            WorkDirGuard::Read(guard) => guard.dir.hold(path, active),
            WorkDirGuard::Write(guard) => guard.dir.hold(path, active),
        }
    }
}

/// Inner struct with a drop implementation that cleans up the graphs.
pub struct DataInner {
    /// The server working directory. Operations that modify the underlying server
    /// filesystem should always acquire the guards from this struct.
    ///
    /// Note that lock acquisition order should always be `work_dir` -> `cache` guards
    /// to prevent deadlocks.
    pub(crate) work_dir: Arc<WorkDir>,
    /// Cache holding graphs loaded from disk.
    pub(crate) cache: GraphCache,
    #[cfg(feature = "vectors")]
    pub(crate) vector_cache: LazyDiskVectorCache,
    pub(crate) graph_args: Args,
    pub(crate) read_only: ReadOnlyGraphs,
    /// Graphs served writable whatever `read_only` says.
    writable: parking_lot::RwLock<HashSet<String>>,
    pub(crate) allowed_parquet_paths: Vec<PathBuf>,
    /// One stage per graph path; delete and overwrite wait for it.
    // shortcut: one small entry per path ever staged, never removed; prune if paths churn heavily.
    staging: parking_lot::Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

/// Held while a stage of a graph runs.
pub type StageClaim = OwnedMutexGuard<()>;

impl Drop for DataInner {
    fn drop(&mut self) {
        self.cache.flush_and_clear();
    }
}

/// Outer data struct that wraps the inner data to make sure it is only dropped once.
#[derive(Clone)]
pub struct Data {
    pub inner: Arc<DataInner>,
    /// Enforced on requests through this `Data`; `None` on the policy's unrestricted probe `Data`.
    /// Keeps the policy alive, as `DataInner` only holds it weakly.
    pub auth_policy: Option<Arc<dyn AuthorizationPolicy>>,
}

impl Data {
    pub fn new(work_dir: &Path, configs: &AppConfig, graph_args: Args) -> Self {
        let cache_configs = &configs.cache;
        let cache = GraphCache::new(cache_configs.capacity as usize);

        Self {
            inner: Arc::new(DataInner {
                work_dir: WorkDir::new(work_dir),
                cache,
                #[cfg(feature = "vectors")]
                vector_cache: LazyDiskVectorCache::new(work_dir.join(".vector-cache")),
                graph_args,
                read_only: ReadOnlyGraphs::from_config(cache_configs),
                writable: Default::default(),
                allowed_parquet_paths: configs.parquet.allowed_paths.clone(),
                staging: Default::default(),
            }),
            auth_policy: None,
        }
    }

    pub fn work_dir(&self) -> &Arc<WorkDir> {
        &self.inner.work_dir
    }

    /// Serves the graph at `path` writable from its next open, whatever the read-only settings
    /// say (`true`), or by those settings again (`false`). An open handle keeps its mode.
    pub fn set_writable(&self, path: &str, writable: bool) {
        let path = canonical_path(path);
        let mut paths = self.inner.writable.write();
        if writable {
            // Old versions are served only while read-only.
            self.inner.cache.forget_versions(&path);
            paths.insert(path.into_owned());
        } else {
            paths.remove(&*path);
        }
    }

    fn is_read_only(&self, path: &str) -> bool {
        let path = canonical_path(path);
        !self.inner.writable.read().contains(&*path) && self.inner.read_only.is_read_only(&path)
    }

    /// Runs the write gate, if one is set.
    pub(crate) fn check_write(&self, path: &str, write: GraphWrite) -> Result<(), GQLError> {
        let Some(gate) = self.inner.work_dir.write_gate.get() else {
            return Ok(());
        };
        gate(&graph_name(path), write).map_err(|refused| {
            let graph = path.to_owned();
            match refused {
                WriteRefused::Elsewhere => GQLError::WriteElsewhere { graph },
                WriteRefused::Unsupported => GQLError::WriteUnsupported { graph },
            }
        })
    }

    fn stage_lock(&self, path: &str) -> Arc<Mutex<()>> {
        self.inner
            .staging
            .lock()
            .entry(canonical_path(path).into_owned())
            .or_default()
            .clone()
    }

    /// One stage per graph: a second stage would clear a running stage's folder.
    pub fn claim_stage(&self, path: &str) -> Result<StageClaim, GraphError> {
        self.stage_lock(path)
            .try_lock_owned()
            .map_err(|_| StageError::InProgress.into())
    }

    /// Handed to whatever writes to the graph at `path`, so its successful writes reach the policy.
    pub(crate) fn mutation_notifier(&self, path: &str) -> MutationNotifier {
        MutationNotifier::new(self.auth_policy.clone(), path)
    }

    /// Report a successful whole-graph mutation (create, delete, replace, move, ...) of `path`.
    pub(crate) fn notify_graph_mutated(&self, path: &str) {
        if let Some(policy) = &self.auth_policy {
            policy.on_graph_mutated(path);
        }
    }

    pub(crate) fn set_auth_policy(&mut self, policy: Arc<dyn AuthorizationPolicy>) {
        self.inner.cache.set_auth_policy(&policy);
        self.auth_policy = Some(policy)
    }

    /// Returns `Ok(())` if `path` is permitted by the parquet allowlist, otherwise an error
    /// describing why the path was rejected.
    /// When `allowed_parquet_paths` is empty, no path is permitted.
    /// As a rule, no paths within the working directory are allowed.
    pub fn is_parquet_path_allowed(&self, path: &Path) -> Result<(), ParquetPathError> {
        let canonical_path = path
            .canonicalize()
            .map_err(|_| ParquetPathError::Unresolvable(path.to_path_buf()))?;

        if let Ok(canonical_work_dir) = self.inner.work_dir.path().canonicalize() {
            if canonical_path.starts_with(canonical_work_dir) {
                return Err(ParquetPathError::WithinWorkDir(path.to_path_buf()));
            }
        }

        let allowed = self.inner.allowed_parquet_paths.iter().any(|allowed| {
            allowed
                .canonicalize()
                .map(|c| canonical_path.starts_with(c))
                .unwrap_or(false)
        });

        if allowed {
            Ok(())
        } else {
            Err(ParquetPathError::NotAllowed(path.to_path_buf()))
        }
    }

    /// Validates that `ns_path` exists and is a namespace, returning the `Namespace`
    /// so callers can enumerate descendants via `get_all_children()`.
    pub async fn get_namespace(&self, ns_path: &str) -> Result<Namespace, PathValidationError> {
        let work_dir = self.inner.work_dir.read().await;
        Namespace::try_new(work_dir.into(), ns_path.to_string())
    }

    /// The graph for a folder, from the cache or from disk, with no permission check: callers here
    /// have already been authorised.
    ///
    /// # ⚠ Bypasses all permission checks — do not call from resolvers directly.
    /// Use `get_graph_with_read_permission`, `get_raw_graph_with_read_permission`, or
    /// `get_graph_with_write_permission` instead. Server plugins may call it for graphs they manage.
    /// It follows the active version, never a read hold.
    pub async fn get_graph_unchecked(&self, path: &str) -> Result<GraphWithVectors, GQLError> {
        // Fast path without the work_dir guard if the graph is in the cache.
        if let Some(graph) = self.inner.cache.get(path) {
            return Ok(graph);
        }

        // Acquire the work_dir guard to read the graph from disk.
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;

        Ok(self
            .inner
            .cache
            .get_or_insert(path, self.read_active_from_disk(folder))
            .await?)
    }

    /// [`Self::get_graph_unchecked`] at `version`; `None` is the active version, or what a read
    /// hold gives. Old versions are served only for read-only graphs.
    async fn get_graph_version(
        &self,
        path: &str,
        mut version: Option<u32>,
    ) -> Result<GraphWithVectors, GQLError> {
        if self.inner.work_dir.read_hold.get().is_some() {
            let active = match self.inner.cache.get(path) {
                Some(graph) => graph.folder().version(),
                None => {
                    let work_dir = self.inner.work_dir.read().await.into();
                    ExistingGraphFolder::try_from(work_dir, path)?.version()
                }
            };
            match self.inner.work_dir.hold(path, active) {
                Some(ReadHold::Hidden) => {
                    return Err(PathValidationError::GraphNotExistsError(path.into()).into())
                }
                // Pinned even at the active version: a swap may land before the fetch.
                Some(ReadHold::At(held)) => version = version.or(Some(held)),
                None => {}
            }
        }
        let Some(version) = version else {
            return self.get_graph_unchecked(path).await;
        };
        // One handle under two keys would count as in use in both and never be evicted.
        if let Some(graph) = self
            .inner
            .cache
            .get(path)
            .filter(|graph| graph.folder().version() == version)
        {
            return Ok(graph);
        }
        if let Some(graph) = self.inner.cache.get_version(path, version) {
            return Ok(graph);
        }
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let mut active = folder.version();
        if active == version {
            #[cfg(test)]
            pause::at(Gap::ExactVersionActive).await;
            let graph = self
                .inner
                .cache
                .get_or_insert(path, self.read_active_from_disk(folder.clone()))
                .await?;
            // Otherwise a swap moved on meanwhile and `version` is now an old one.
            if graph.folder().version() == version {
                return Ok(graph);
            }
            active = graph.folder().version();
        }
        if !self.is_read_only(path) {
            return Err(GQLError::VersionUnsupported {
                graph: path.into(),
                version,
                active,
            });
        }
        let folder = folder.with_version(version)?;
        Ok(self
            .inner
            .cache
            .get_or_insert_version(path, version, self.read_graph_from_disk(folder))
            .await?)
    }

    /// What reads through the write handle `graph` see instead of it: what a read hold gives,
    /// when that is another version.
    pub(crate) async fn read_view(
        &self,
        graph: &GraphWithVectors,
    ) -> Result<Option<GraphWithVectors>, GQLError> {
        if self.inner.work_dir.read_hold.get().is_none() {
            return Ok(None);
        }
        let held = self
            .get_graph_version(graph.folder().local_path(), None)
            .await?;
        Ok((held.folder().version() != graph.folder().version()).then_some(held))
    }

    /// The version readers of `folder` get when they name none.
    pub(crate) async fn served_active(
        &self,
        folder: &UnlockedGraphFolder,
    ) -> Result<u32, GQLError> {
        // With no hook, raph.json as before: no work dir lock.
        if self.inner.work_dir.read_hold.get().is_none() {
            let folder = folder.clone();
            let active = blocking_compute(move || folder.graph_folder().root().active_version());
            return Ok(active.await??);
        }
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, folder.local_path())?;
        Ok(folder.served()?.version())
    }

    /// The live version of the graph at `path`: [`WorkDir::set_live_version`].
    pub(crate) fn live_version(&self, path: &str) -> Option<u64> {
        self.inner.work_dir.live_version(path)
    }

    /// The plugin data of the served graph at `path` and `version` (`None`: the active version).
    pub async fn plugin_data(
        &self,
        path: &str,
        version: Option<u32>,
    ) -> Result<PluginData, GQLError> {
        Ok(self
            .get_graph_version(path, version)
            .await?
            .plugin_data()
            .clone())
    }

    /// Whether `filter` can be applied to the graph at `path`. Policies use it to
    /// tell a per-caller value that cannot be compared from a grant that is wrong:
    /// the error says which of the two it was.
    ///
    /// # ⚠ Does no permission check — the caller must already have authorised `path`.
    /// Loading and error reporting here would otherwise reveal whether a graph exists.
    pub async fn access_filter_applies(
        &self,
        path: &str,
        version: Option<u32>,
        filter: &GqlFilter,
    ) -> Result<(), AccessFilterError> {
        let graph = self
            .get_graph_version(path, version)
            .await
            .map_err(AccessFilterError::Load)?
            .graph()
            .clone()
            .into_dynamic();
        let filter = filter.clone();
        blocking_compute(move || graph.filter(filter).map(|_| ()))
            .await
            .map_err(|error| AccessFilterError::Load(error.into()))?
            .map_err(AccessFilterError::DoesNotApply)
    }

    /// Test-only: direct graph load without permission checks.
    #[cfg(test)]
    pub(crate) async fn get_graph_for_test(
        &self,
        path: &str,
    ) -> Result<GraphWithVectors, GQLError> {
        self.get_graph_unchecked(path).await
    }

    /// The work dir write lock, for replacing or deleting the graph at `path`. The graph is first
    /// taken out of the cache and flushed, which waits for queries still using it. Waiting here
    /// rather than under the lock leaves other graphs loadable meanwhile. The write gate is asked
    /// again after each wait.
    pub(crate) async fn write_work_dir_replacing(
        &self,
        path: &str,
    ) -> Result<WorkDirWriteGuard, GQLError> {
        self.replacing(path, || self.check_write(path, GraphWrite::Other))
            .await
    }

    /// [`Self::write_work_dir_replacing`], with `ask` standing for the write gate.
    async fn replacing<E>(
        &self,
        path: &str,
        ask: impl Fn() -> Result<(), E>,
    ) -> Result<WorkDirWriteGuard, E> {
        let stage = self.stage_lock(path);
        loop {
            // A read-only swap does not wait for a running stage, so wait here: it writes under
            // this root. The lock is not held while waiting, so a new stage is not refused falsely.
            drop(stage.clone().lock_owned().await);
            // Before the graph is taken out: a refused graph may have a user that never lets go.
            ask()?;
            #[cfg(test)]
            pause::at(Gap::ReplacingUnclaimed).await;
            // A stage that started meanwhile needs the work dir to finish, so wait for it unguarded.
            if let Some(guard) = self.replacing_unless_staged(path).await {
                // The answer cannot change while the claim is held.
                ask()?;
                return Ok(guard);
            }
        }
    }

    /// The work dir write lock with the stage claim of `path`, taken once the active graph is out
    /// of the cache; None while a stage holds the claim. The claim is held while the graph is
    /// taken out, so no stage starts from it, and let go before the flush waits for its readers.
    async fn replacing_unless_staged(&self, path: &str) -> Option<WorkDirWriteGuard> {
        let claim = self.stage_lock(path).try_lock_owned().ok()?;
        let flush = |graph| async move {
            drop(claim);
            flush_graph(graph).await
        };
        self.inner.cache.invalidate_with(path, flush).await;
        let claim = self.stage_lock(path).try_lock_owned().ok()?;
        Some(self.replacing_claimed(path, claim).await)
    }

    /// The work dir write lock, holding `claim` until it is let go.
    async fn replacing_claimed(&self, path: &str, claim: StageClaim) -> WorkDirWriteGuard {
        let mut guard = self.inner.work_dir.write().await;
        // Under the write guard: no open of an old version is in flight.
        self.inner.cache.forget_versions(path);
        // Let go with the guard: a stage starting before then is refused, never waited for.
        guard._stage = Some(Arc::new(claim));
        guard
    }

    pub async fn get_cached_graph(&self, path: &str) -> Option<GraphWithVectors> {
        self.inner.cache.get(path)
    }

    pub async fn insert_graph(
        &self,
        writeable_folder: ValidWriteableGraphFolder,
        graph: MaterializedGraph,
    ) -> Result<(), InsertionError> {
        let key = writeable_folder.local_path().to_owned();
        let args = self.inner.graph_args.clone();

        self.inner
            .cache
            .insert_or_replace_with(&key, |old_graph| async {
                flush_graph(old_graph).await;

                let (graph, existing) = blocking_compute(move || {
                    let (is_dirty, new_graph) = writeable_folder.write_graph_data(graph, args)?;
                    let existing = writeable_folder.finish()?.as_existing()?;
                    let graph = GraphWithVectors::new(new_graph, None, existing.clone());
                    graph.set_dirty(is_dirty);
                    Ok::<_, InsertionError>((graph, existing))
                })
                .await??;
                self.serve_written(graph, existing)
                    .await
                    .map_err(|e| InsertionError::from_graph_err(&key, e))
            })
            .await?;
        self.notify_graph_mutated(&key);

        Ok(())
    }

    /// Insert a graph serialized from a graph folder.
    pub async fn insert_graph_as_bytes<R: Read + Seek + Send + 'static>(
        &self,
        folder: ValidWriteableGraphFolder,
        bytes: R,
    ) -> Result<(), InsertionError> {
        let key = folder.local_path().to_owned();
        let args = self.inner.graph_args.clone();
        let path = key.clone();

        self.inner
            .cache
            .insert_or_replace_with(&key, |old_graph| async move {
                flush_graph(old_graph).await;

                let existing = blocking_io(move || {
                    folder.write_graph_bytes(bytes, args)?;
                    folder.finish()?.as_existing()
                })
                .await?;

                // Writable first: recovers a folder zipped from a live writer; its drop shuts it down.
                async {
                    let graph = self.open_folder(existing.clone(), false).await?;
                    self.serve_written(graph, existing).await
                }
                .await
                .map_err(|e| InsertionError::from_graph_err(&path, e))
            })
            .await?;
        self.notify_graph_mutated(&key);
        Ok(())
    }

    pub async fn delete_graph(&self, path: &str) -> Result<(), DeletionError> {
        let ungated = self.replacing(path, || Ok::<_, Infallible>(())).await;
        let work_dir = ungated.unwrap_or_else(|never| match never {});
        self.delete_graph_under(work_dir, path).await
    }

    /// [`Self::delete_graph`] for a request: the write gate is asked again once the wait is over.
    pub(crate) async fn delete_graph_checked(&self, path: &str) -> Result<(), GQLError> {
        let work_dir = self.write_work_dir_replacing(path).await?;
        Ok(self.delete_graph_under(work_dir, path).await?)
    }

    async fn delete_graph_under(
        &self,
        work_dir: WorkDirWriteGuard,
        path: &str,
    ) -> Result<(), DeletionError> {
        let graph_folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let key = graph_folder.local_path().to_string();
        let dirty_file = mark_dirty(graph_folder.root()).map_err(|err| {
            DeletionError::from_inner(path, MutationErrorInner::InvalidInternal(err))
        })?;

        self.inner
            .cache
            .invalidate_with(&key, |old_graph| async {
                flush_graph(old_graph).await;

                blocking_io(move || {
                    fs::remove_dir_all(graph_folder.root())?;
                    fs::remove_file(dirty_file)?;
                    Ok::<_, MutationErrorInner>(())
                })
                .await
            })
            .await
            .map_err(|err| DeletionError::from_inner(path, err))?;
        self.notify_graph_mutated(path);
        Ok(())
    }

    pub async fn delete_namespace(
        &self,
        namespace: Namespace,
        descendants: &Vec<NamespacedItem>,
    ) -> Result<(), GQLError> {
        let path = namespace.local_path();
        if path.is_empty() {
            return Err(DeletionError::PathValidation(PathValidationError::EmptyPath).into());
        }
        // The caller holds the work dir write lock, which a finishing stage waits for: fail, never wait.
        let graphs = descendants.iter().filter_map(|item| match item {
            NamespacedItem::MetaGraph(g) => Some(g.local_path()),
            _ => None,
        });
        let _stages = graphs
            .clone()
            .map(|graph| {
                self.claim_stage(graph).map_err(|e| {
                    DeletionError::from_inner(graph, MutationErrorInner::GraphError(e))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        // The answer the gate gave the caller may no longer hold, and cannot change under the claims.
        for graph in graphs {
            self.check_write(graph, GraphWrite::Other)?;
        }
        let root = namespace.current_dir().to_path_buf();
        let dirty_file = mark_dirty(&root).map_err(|err| {
            DeletionError::from_inner(path, MutationErrorInner::InvalidInternal(err))
        })?;

        for item in descendants {
            if let NamespacedItem::MetaGraph(g) = item {
                self.inner
                    .cache
                    .invalidate_with(g.local_path(), |old_graph| async {
                        flush_graph(old_graph).await;
                    })
                    .await;
                self.inner.cache.forget_versions(g.local_path());
            }
        }

        blocking_io(move || {
            fs::remove_dir_all(&root)?;
            fs::remove_file(dirty_file)?;
            Ok::<_, MutationErrorInner>(())
        })
        .await
        .map_err(|err| DeletionError::from_inner(path, err))?;
        for item in descendants {
            if let NamespacedItem::MetaGraph(g) = item {
                self.notify_graph_mutated(g.local_path());
            }
        }
        Ok(())
    }

    pub async fn create_namespace(&self, path: &str) -> Result<(), InsertionError> {
        let work_dir = self.inner.work_dir.write().await;
        let target = validate_path_for_namespace_create(work_dir.to_path_buf(), path)?;
        let mut cleanup_root = target.as_path();
        while let Some(parent) = cleanup_root.parent() {
            if parent.is_dir() {
                break;
            }
            cleanup_root = parent;
        }
        let dirty_file = mark_dirty(cleanup_root).map_err(|err| {
            InsertionError::from_inner(path, MutationErrorInner::InvalidInternal(err))
        })?;
        blocking_io(move || {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::create_dir(&target)?;
            fs::remove_file(dirty_file)?;
            Ok::<_, MutationErrorInner>(())
        })
        .await
        .map_err(|err| InsertionError::from_inner(path, err))?;
        Ok(())
    }

    /// Rebuild the whole index for a graph.
    #[cfg(feature = "vectors")]
    pub(crate) async fn vectorise_folder(
        &self,
        path: &str,
        template: &DocumentTemplate,
        model: CachedEmbeddingModel,
    ) -> Result<(), GQLError> {
        let template = template.clone();
        self.index_folder(path, move |graph, path| async move {
            Ok(graph.vectorise(model, template, Some(&path), true).await?)
        })
        .await
    }

    /// Embed only the entities missing from an existing index. Errors if there is no index yet or
    /// the template or model has changed — rebuilding is what covers those.
    #[cfg(feature = "vectors")]
    pub(crate) async fn vectorise_missing_in_folder(
        &self,
        path: &str,
        template: &DocumentTemplate,
        model: CachedEmbeddingModel,
    ) -> Result<(), GQLError> {
        let template = template.clone();
        self.index_folder(path, move |graph, path| async move {
            Ok(graph
                .vectorise_missing(model, template, &path, true)
                .await?)
        })
        .await
    }

    /// Run an indexing operation against a graph's vectors under the cache guard, keeping the
    /// vectors it already had if the operation fails and reporting the failure to the caller.
    #[cfg(feature = "vectors")]
    async fn index_folder<F, Fut>(&self, path: &str, index: F) -> Result<(), GQLError>
    where
        F: FnOnce(MaterializedGraph, PathBuf) -> Fut,
        Fut: std::future::Future<Output = Result<VectorisedGraph<MaterializedGraph>, GraphError>>,
    {
        let graph = self.get_graph_unchecked(path).await?;
        let version = graph.folder().version();
        let vectors_path = graph.folder().graph_folder().vectors_path()?;

        // The indexing itself runs with no cache guard held: it embeds the whole graph, and holding
        // the entry would block every read of this graph for the duration. Readers keep being served
        // by the vectors currently in the entry while this runs.
        let vectors = index(graph.graph().clone(), vectors_path)
            .await
            .map_err(|error| {
                error!(
                    "An error occurred when trying to vectorise graph {}: {}",
                    path,
                    error_chain(&error)
                );
                error
            })?;

        // Swapping the new index in is the only part that needs the guard, and it is quick. On the
        // error path above the entry is never touched, so a failed vectorise leaves the graph with
        // exactly the vectors it had.
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?.with_version(version)?;

        // A swap, delete or eviction happened while indexing: never attach these vectors to
        // another version.
        let replaced =
            || InsertionError::from_inner(path, MutationErrorInner::CacheReplacementError);
        let swapped = &AtomicBool::new(false);
        self.inner
            .cache
            .insert_or_replace_with(path, |old_graph| async move {
                let current = old_graph.ok_or_else(replaced)?;
                if current.folder().version() != version {
                    // Put back as it was: an error would drop the entry unflushed.
                    swapped.store(true, atomic::Ordering::Relaxed);
                    return Ok(current);
                }
                let updated = GraphWithVectors::new(current.graph().clone(), Some(vectors), folder);
                updated.set_dirty(current.is_dirty());
                Ok::<_, GQLError>(updated)
            })
            .await?;
        if swapped.load(atomic::Ordering::Relaxed) {
            return Err(replaced().into());
        }
        Ok(())
    }

    pub async fn get_all_graph_folders(&self) -> impl Iterator<Item = ExistingGraphFolder> {
        let work_dir = self.inner.work_dir.read().await;

        WalkDir::new(work_dir.path())
            .into_iter()
            .filter_map(move |e| {
                let entry = e.ok()?;
                let path = entry.path();
                let relative = get_relative_path(work_dir.path(), path).ok()?;
                let folder =
                    ExistingGraphFolder::try_from(work_dir.clone().into(), &relative).ok()?;
                Some(folder)
            })
    }

    /// Finish a stage, returning the new version. With `set_active`, a read-only graph's swap only
    /// moves the pointer: readers of the old version are never waited for.
    pub(crate) async fn stage_finish(
        &self,
        mut graph: StagedGraph,
        set_active: bool,
    ) -> Result<u32, GQLError> {
        // Held until the pointer moves: a stage started earlier would build on the old version.
        let _claim = graph.claim.take();
        let graph_path = graph.graph_path().to_string();
        let new_version = graph.version()?;

        if !set_active || self.is_read_only(&graph_path) {
            let new_graph = graph.finish().await??;
            // The writer's drop flushes: keep it off async workers.
            blocking_io(move || drop(new_graph)).await;
            if set_active {
                self.set_active_version(&graph_path, new_version).await?;
            }
            return Ok(new_version);
        }

        #[cfg(test)]
        pause::at(Gap::StageFinishing).await;
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, &graph_path)?;
        let data = self.clone();

        self.inner
            .cache
            .insert_or_replace_with(&graph_path.clone(), |old_graph| async move {
                // The old graph needs to stay pinned and read-locked until it is swapped out
                // from the cache, which means `finish` has to happen under the cache guard.
                let new_graph = graph
                    .finish()
                    .await?
                    .map_err(|e| InsertionError::from_graph_err(&graph_path, e))?;

                // The active version should only be changed when there are no other
                // references to the old graph and it is fully flushed to disk.
                flush_graph(old_graph).await;

                let folder_clone = folder.clone();
                blocking_io(move || -> Result<(), GraphError> {
                    Ok(folder_clone
                        .graph_folder()
                        .set_active_version(new_version)?)
                })
                .await
                .map_err(|e| InsertionError::from_graph_err(&graph_path, e))?;

                let folder = folder
                    .with_version(new_version)
                    .map_err(|e| InsertionError::from_graph_err(&graph_path, e))?;
                let graph = GraphWithVectors::new(new_graph, None, folder);
                graph.set_dirty(false);
                data.notify_graph_mutated(&graph_path);
                Ok::<_, InsertionError>(graph)
            })
            .await?;

        Ok(new_version)
    }

    /// Serve `version` of the graph at `path`; any finished version on disk can be activated.
    /// A read-only graph's swap only moves the pointer and never waits for readers.
    pub async fn set_active_version(&self, path: &str, version: u32) -> Result<(), GQLError> {
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        // Before the cache is touched.
        let not_replaced = folder.graph_folder().check_not_replaced(version);
        not_replaced.map_err(GraphError::from)?;
        let folder = folder.with_version(version)?;
        let path_owned = path.to_string();
        let data = self.clone();

        if self.is_read_only(path) {
            let new = self.read_graph_from_disk(folder.clone()).await?;
            return self
                .inner
                .cache
                .insert_or_replace_with(path, |old| async move {
                    // A handle opened before `set_writable(path, false)` may hold unsaved writes.
                    let new = match old {
                        Some(old) if !old.core_graph().is_immutable() => {
                            drop(new);
                            // shortcut: a write still running on `old` may land after the save; wait for its handles if needed
                            blocking_io(move || old.persist()).await?;
                            data.read_graph_from_disk(folder.clone()).await?
                        }
                        _ => new,
                    };
                    blocking_io(move || folder.graph_folder().set_active_version(version)).await?;
                    data.notify_graph_mutated(&path_owned);
                    Ok::<_, GQLError>(new)
                })
                .await;
        }

        self.inner
            .cache
            .insert_or_replace_with(path, |old_graph| async move {
                flush_graph(old_graph).await;

                let folder_clone = folder.clone();
                blocking_io(move || -> Result<(), GraphError> {
                    Ok(folder_clone.graph_folder().set_active_version(version)?)
                })
                .await
                .map_err(|e| InsertionError::from_graph_err(&path_owned, e))?;
                data.notify_graph_mutated(&path_owned);
                self.read_graph_from_disk(folder)
                    .await
                    .map_err(|e| InsertionError::from_graph_err(&path_owned, e))
            })
            .await?;

        Ok(())
    }

    /// Resolves an overwrite of the graph at `path` that kept `kept` (see
    /// [`WorkDir::set_overwrite_keep`]): serves `active`, or leaves the pointer where it is when
    /// None, and removes the versions `remove` picks from those it is given, then the marker.
    /// Returns false if no marker names `kept`. Fails, rather than waits, while a stage of the
    /// graph runs.
    pub async fn resolve_replaced(
        &self,
        path: &str,
        kept: u32,
        active: Option<u32>,
        remove: impl Fn(&[u32]) -> Vec<u32> + Send + Sync + 'static,
    ) -> Result<bool, GQLError> {
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        let replaced = folder.graph_folder().replaced().map_err(GraphError::from)?;
        if replaced.map(|replaced| replaced.kept) != Some(kept) {
            return Ok(false);
        }
        let mut evict = active.is_some_and(|active| folder.version() != active);
        let unmoved = active.unwrap_or(folder.version());
        let root = folder.graph_folder().root().to_owned();
        drop(folder);
        let remove = Arc::new(remove);
        // Readers of a doomed version are waited for unlocked, as a delete waits.
        let (listing, listed_root) = (remove.clone(), root.clone());
        let doomed = blocking_io(move || listed_root.all_versions().map(|listed| listing(&listed)));
        for version in doomed.await.map_err(GraphError::from)? {
            if version != unmoved {
                self.inner
                    .cache
                    .invalidate_version_with(path, version, flush_graph)
                    .await;
            }
        }
        // With the stage claim too: the crash cleanup removes any write in progress.
        let (_work_dir, active) = loop {
            // Claimed before the flush, which would wait for a running stage to end.
            let claim = self.stage_lock(path).try_lock_owned();
            let claim = claim.map_err(|_| GraphError::from(StageError::InProgress))?;
            if evict {
                self.inner.cache.invalidate_with(path, flush_graph).await;
                #[cfg(test)]
                pause::at(Gap::UndoEvicted).await;
            }
            let work_dir = self.replacing_claimed(path, claim).await;
            // A read loaded the graph again since it was taken out: take it out again unlocked.
            if evict && self.inner.cache.contains_key(path) {
                continue;
            }
            let pointer = root.active_version().map_err(GraphError::from)?;
            match active {
                None => break (work_dir, pointer),
                Some(active) if evict || pointer == active => break (work_dir, active),
                // The pointer moved before the lock was taken.
                Some(_) => evict = true,
            }
        };
        let resolved = blocking_io(move || {
            GraphFolder::from(root).resolve_replaced(kept, active, |listed| remove(listed))
        });
        let resolved = resolved.await.map_err(GraphError::from)?;
        self.notify_graph_mutated(path);
        Ok(resolved)
    }

    /// Opens the version active now: a swap may have moved the pointer since `folder` was pinned.
    async fn read_active_from_disk(
        &self,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        let active = folder.graph_folder().root().active_version()?;
        let folder = if active == folder.version() {
            folder
        } else {
            folder.with_version(active)?
        };
        self.read_graph_from_disk(folder).await
    }

    async fn read_graph_from_disk(
        &self,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        let read_only = self.is_read_only(folder.local_path());
        self.open_folder(folder, read_only).await
    }

    async fn open_folder(
        &self,
        folder: ExistingGraphFolder,
        read_only: bool,
    ) -> Result<GraphWithVectors, GraphError> {
        let args = self.inner.graph_args.clone();
        #[cfg(feature = "vectors")]
        let cache = self.inner.vector_cache.clone();
        let graph = GraphWithVectors::read_from_folder(
            &folder,
            #[cfg(feature = "vectors")]
            &cache,
            args,
            read_only,
        )
        .await?;

        // Still needed for in-memory graphs; a no-op on a read-only disk open.
        Ok(if read_only {
            graph.into_read_only()
        } else {
            graph
        })
    }

    /// A read-only disk graph is served from a read-only open, never from the writer that built it.
    async fn serve_written(
        &self,
        graph: GraphWithVectors,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        if !self.is_read_only(folder.local_path()) {
            return Ok(graph);
        }
        // Reopening an in-memory graph would decode it again.
        if graph.graph().disk_storage_path().is_none() {
            return Ok(graph.into_read_only());
        }
        // The writer's drop flushes and marks the folder shut down.
        blocking_io(move || drop(graph)).await;
        self.read_graph_from_disk(folder).await
    }
}

// ---------------------------------------------------------------------------
// Data permission methods
// ---------------------------------------------------------------------------

impl Data {
    /// Loads and filters the graph using an already-verified permission.
    async fn load_filtered(
        &self,
        path: &str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<DynGraphWithFolder, GQLError> {
        let (view, _pin) = self
            .load_filtered_pinned(path, version, graph_type, filter)
            .await?;
        Ok(view)
    }

    /// [`Self::load_filtered`], with the graph pinned in the cache until the [`GraphPin`] drops.
    /// `version` is the version to read; `None` is the active version.
    ///
    /// ⚠ Skips permission checks: `filter` must come from an already-verified permission.
    pub async fn load_filtered_pinned(
        &self,
        path: &str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<(DynGraphWithFolder, GraphPin), GQLError> {
        let gwv = self.get_graph_version(path, version).await?;
        let typed_graph = match graph_type {
            Some(GqlGraphType::Event) => match gwv.graph() {
                MaterializedGraph::EventGraph(g) => MaterializedGraph::EventGraph(g.clone()),
                MaterializedGraph::PersistentGraph(g) => {
                    MaterializedGraph::EventGraph(g.event_graph())
                }
            },
            Some(GqlGraphType::Persistent) => match gwv.graph() {
                MaterializedGraph::EventGraph(g) => {
                    MaterializedGraph::PersistentGraph(g.persistent_graph())
                }
                MaterializedGraph::PersistentGraph(g) => {
                    MaterializedGraph::PersistentGraph(g.clone())
                }
            },
            None => gwv.graph().clone(),
        };

        let raw = typed_graph.into_dynamic();
        let graph = match filter {
            Some(f) => apply_access_filter(raw, f).await?,
            None => raw,
        };
        let view = DynGraphWithFolder::new(gwv.folder().clone(), graph);
        Ok((view, GraphPin::new(gwv)))
    }

    /// The read a refinement resolved to, applying its filter if it has one.
    async fn load_refined(
        &self,
        path: &str,
        version: Option<u32>,
        refined: MaybeCachedFilteredRead,
        graph_type: Option<GqlGraphType>,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph), GQLError> {
        match refined {
            MaybeCachedFilteredRead::FromCache(prepared) => Ok(prepared.into_parts()),
            MaybeCachedFilteredRead::Filter(filter) => Ok(self
                .load_filtered(path, version, graph_type, filter.as_ref())
                .await?
                .into_parts()),
        }
    }

    /// For the `graph()` resolver: permission denial → `Ok(None)` (null to client, hides
    /// existence and access level). Load failure → `Err` (graph was deleted, etc.).
    /// `version` is the version to read; `None` is the active version.
    pub async fn get_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
        version: Option<u32>,
    ) -> Result<Option<(UnlockedGraphFolder, DynamicGraph)>, GQLError> {
        match require_at_least_read(ctx, &self.auth_policy, path) {
            Ok(perm) => match refine(ctx, &self.auth_policy, path, version, graph_type, perm).await
            {
                Ok(refined) => {
                    let (folder, graph) = self
                        .load_refined(path, version, refined, graph_type)
                        .await?;
                    // Recorded only once served, so a hidden graph never shows up.
                    versions::record(ctx, path, folder.version());
                    Ok(Some((folder, graph)))
                }
                // Refinement denied access — hide the graph, as with any other read denial.
                Err(GQLError::Permission(_)) => Ok(None),
                // The read was allowed but could not be prepared, as `load_refined` reports it.
                Err(e) => Err(e),
            },
            Err(_) => Ok(None),
        }
    }

    /// For resolvers that must surface the specific denial reason (`receive_graph`,
    /// `create_subgraph`). A caller with no namespace visibility gets "does not exist"
    /// (hides graph existence). A caller who can already see the graph in listings gets
    /// "Access denied" (they already know it's there; now they know they need READ).
    pub(crate) async fn get_graph_requiring_read(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph), GQLError> {
        let perm = require_at_least_read(ctx, &self.auth_policy, path)?;
        let refined = refine(ctx, &self.auth_policy, path, None, graph_type, perm).await?;
        let (folder, graph) = self.load_refined(path, None, refined, graph_type).await?;
        versions::record(ctx, path, folder.version());
        Ok((folder, graph))
    }

    /// Checks read permission then returns the raw `GraphWithVectors` (unfiltered).
    /// Use for copy/move operations where the caller needs the raw storage handle —
    /// O(1) Arc clone, no materialization. Row filters are intentionally not applied:
    /// the destination will have its own access controls.
    pub(crate) async fn get_raw_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
    ) -> Result<GraphWithVectors, GQLError> {
        let res = require_at_least_read(ctx, &self.auth_policy, path)?;
        if res.level() < PermissionLevel::Read {
            return Err(PermissionError::GraphUnfilteredReadRequired {
                graph: path.to_string(),
            }
            .into());
        }
        let graph = self.get_graph_version(path, None).await?;
        versions::record(ctx, path, graph.folder().version());
        Ok(graph)
    }

    /// Checks write permission then returns the raw `GraphWithVectors` for mutation operations.
    pub(crate) async fn get_graph_with_write_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        write: GraphWrite,
    ) -> Result<GraphWithVectors, GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        self.check_write(path, write)?;
        let graph = self.get_graph_unchecked(path).await?;
        versions::record(ctx, path, graph.folder().version());
        Ok(graph)
    }

    /// Checks read permission then returns the vectorised graph, if any.
    /// Returns `None` for filtered-access users: embeddings are computed from the full graph
    /// and search results cannot be retroactively row-filtered.
    #[cfg(feature = "vectors")]
    pub(crate) async fn get_vectors_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
    ) -> Result<Option<GqlVectorisedGraph>, GQLError> {
        let perm = require_at_least_read(ctx, &self.auth_policy, path)?;
        if matches!(perm, GraphPermission::Read { filter: Some(_) }) {
            return Ok(None);
        }
        let graph = self.get_graph_version(path, None).await?;
        versions::record(ctx, path, graph.folder().version());
        Ok(graph.vectors().cloned().map(|g| g.into()))
    }
}

/// Flushes the graph to avoid errors due to writing to deleted directory.
///
/// Note that this method waits until it holds the only reference to `graph`.
/// Do NOT call while another clone is still held on the same thread.
async fn flush_graph(graph: Option<GraphWithVectors>) {
    if let Some(old_graph) = graph {
        let inner = old_graph.into_inner().await;
        // A read-only graph takes no writes, so it has nothing to flush.
        if inner.graph.core_graph().is_immutable() {
            return;
        }
        // The flush waits for queries still reading this graph. It waits on its own pool, so
        // queries and writes on other graphs are not held up.
        // best effort: a panic is logged where it is caught
        let _ = blocking_flush(move || {
            if let Err(e) = inner.graph.flush() {
                error!(
                    "Failed to flush old graph {} before replacing: {e}",
                    inner.folder.local_path()
                )
            }
        })
        .await;
    }
}

/// Why a grant's row filter cannot be applied to a graph.
#[derive(thiserror::Error, Debug)]
pub enum AccessFilterError {
    /// The filter does not fit the graph: a value of the wrong type for a property, say.
    #[error("the filter does not fit the graph: {0}")]
    DoesNotApply(#[source] GraphError),
    /// The graph could not be loaded.
    #[error(transparent)]
    Load(GQLError),
}

fn build_redaction(filter: &GraphAccessFilter) -> PropertyRedaction {
    let hp = filter.hidden_properties.as_ref();
    let hm = filter.hidden_metadata.as_ref();
    fn collect(
        keys: Option<&HiddenKeys>,
        pick: fn(&HiddenKeys) -> Option<&Vec<String>>,
    ) -> std::collections::HashSet<String> {
        keys.and_then(pick)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    }
    PropertyRedaction {
        node_hidden_props: collect(hp, |h| h.node.as_ref()),
        node_hidden_meta: collect(hm, |h| h.node.as_ref()),
        edge_hidden_props: collect(hp, |h| h.edge.as_ref()),
        edge_hidden_meta: collect(hm, |h| h.edge.as_ref()),
        graph_hidden_props: collect(hp, |h| h.graph.as_ref()),
        graph_hidden_meta: collect(hm, |h| h.graph.as_ref()),
    }
}

pub(crate) async fn apply_access_filter(
    graph: DynamicGraph,
    f: &GraphAccessFilter,
) -> Result<DynamicGraph, GQLError> {
    let graph = if let Some(row_filter) = f.filter.clone() {
        blocking_compute(move || {
            graph
                .filter(row_filter)
                .map(|g| g.into_dynamic())
                .map_err(|e| {
                    // The stage is logged with the engine's own message; the caller only learns that
                    // the grant is at fault, never what the filter said.
                    match e {
                        GraphError::InvalidFilter(_) => {
                            error!(error = %e, "access filter conversion failed")
                        }
                        _ => error!(error = %e, "access filter application failed"),
                    }
                    GQLError::AccessFilterMisconfigured
                })
        })
        .await??
    } else {
        graph
    };

    let redaction = build_redaction(f);
    if redaction.has_restrictions() {
        Ok(graph.exclude_properties(&redaction).into_dynamic())
    } else {
        Ok(graph)
    }
}

#[cfg(test)]
pub(crate) mod data_tests {
    use super::{GraphWrite, InsertionError, ReadHold, WriteRefused};
    use crate::{
        auth::Access,
        config::app_config::AppConfigBuilder,
        data::Data,
        model::App,
        paths::{
            mark_dirty, ExistingGraphFolder, PathValidationError, ValidGraphPaths, DIRTY_DIRECTORY,
        },
        server::GraphServer,
        test_support::{
            graph_with_nodes, hash_files, run_query, setup_with_graphs, write_versions,
        },
        versions::VersionsExtension,
        GQLError,
    };
    use async_graphql::{dynamic::Schema, UploadValue};
    use dynamic_graphql::{Request, Variables};
    use itertools::Itertools;
    use raphtory::{
        db::api::{
            storage::storage::Args,
            view::{
                internal::{CoreGraphOps, InternalStorageOps},
                IntoDynamic, MaterializedGraph,
            },
        },
        errors::GraphError,
        prelude::*,
        serialise::metadata::replace_graph_in_folder,
    };
    use raphtory_api::core::storage::graph_folder::{
        GraphFolder, GraphFolderError, GraphPaths, DIRTY_PATH, ROOT_RAPH_PATH,
    };
    #[cfg(feature = "vectors")]
    use raphtory_vectors::{
        custom::serve_custom_embedding, storage::OpenAIEmbeddings, template::DocumentTemplate,
        vectorisable::Vectorisable,
    };
    use std::{
        collections::HashMap,
        fs, io,
        io::Cursor,
        path::Path,
        sync::{
            atomic::{AtomicBool, AtomicU32, Ordering},
            Arc,
        },
        time::Duration,
    };
    use tokio::time::{sleep, timeout};

    fn create_graph_folder(path: &Path) {
        // Use empty graph to create folder structure
        fs::create_dir_all(path).unwrap();
        let graph = Graph::new();
        graph.encode(path).unwrap();
    }

    pub(crate) async fn save_graphs_to_work_dir(
        data: &Data,
        graphs: &HashMap<String, MaterializedGraph>,
    ) -> Result<(), InsertionError> {
        let work_dir = data.work_dir().write().await;
        for (name, graph) in graphs.iter() {
            let folder = work_dir.clone().validate_path_for_insert(name, true)?;
            data.insert_graph(folder, graph.clone()).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_read_only_graphs_reject_mutations_and_serve_reads() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        let graph = Graph::new();
        graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
        let path = tmp_work_dir.path().join("g");
        fs::create_dir_all(&path).unwrap();
        graph.encode(&path).unwrap();

        let config = AppConfigBuilder::new().with_cache_read_only(true).build();
        let data = Data::new(tmp_work_dir.path(), &config, Default::default());
        let served = data.get_graph_for_test("g").await.unwrap();
        let served = served.graph().clone().into_events().unwrap();
        assert_eq!(served.count_nodes(), 2);
        assert!(served.add_node(1, 3, NO_PROPS, None, None).is_err());

        let config = AppConfigBuilder::new().build();
        let data = Data::new(tmp_work_dir.path(), &config, Default::default());
        let served = data.get_graph_for_test("g").await.unwrap();
        let served = served.graph().clone().into_events().unwrap();
        assert!(served.add_node(1, 3, NO_PROPS, None, None).is_ok());
    }

    #[tokio::test]
    async fn test_read_only_graphs_list_supersedes_read_only() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        for name in ["locked", "ns/locked", "open"] {
            let graph = Graph::new();
            graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
            let path = tmp_work_dir.path().join(name);
            fs::create_dir_all(&path).unwrap();
            graph.encode(&path).unwrap();
        }

        let config = AppConfigBuilder::new()
            .with_cache_read_only(true)
            .with_cache_read_only_graphs(Some(vec!["locked".into(), "/ns/locked/".into()]))
            .build();
        let data = Data::new(tmp_work_dir.path(), &config, Default::default());
        for (name, read_only) in [("locked", true), ("ns/locked", true), ("open", false)] {
            let served = data.get_graph_for_test(name).await.unwrap();
            let served = served.graph().clone().into_events().unwrap();
            assert_eq!(served.count_nodes(), 2);
            assert_eq!(
                served.add_node(1, 3, NO_PROPS, None, None).is_err(),
                read_only,
                "graph {name}"
            );
        }
    }

    #[tokio::test]
    async fn test_other_spellings_of_a_graph_path_are_rejected() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        for name in ["locked", "ns/locked"] {
            let graph = Graph::new();
            graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
            let path = tmp_work_dir.path().join(name);
            fs::create_dir_all(&path).unwrap();
            graph.encode(&path).unwrap();
        }

        let config = AppConfigBuilder::new()
            .with_cache_read_only_graphs(Some(vec!["locked".into(), "ns/locked".into()]))
            .build();
        let data = Data::new(tmp_work_dir.path(), &config, Default::default());

        // Each of these would otherwise load the graph a second time, as writable.
        for (path, reason) in [
            ("locked/", "Trailing forward slash"),
            ("ns/locked/", "Trailing forward slash"),
            ("locked/.", "current dir"),
            ("locked/./", "Trailing forward slash"),
            ("ns/./locked", "current dir"),
        ] {
            let error = data.get_graph_for_test(path).await.err();
            let error = error.map(|error| error.to_string()).unwrap_or_default();
            assert!(error.contains(reason), "path {path}: {error:?}");
        }
        for name in ["locked", "ns/locked"] {
            let served = data.get_graph_for_test(name).await.unwrap();
            let served = served.graph().clone().into_events().unwrap();
            assert!(served.add_node(1, 3, NO_PROPS, None, None).is_err());
        }

        // Nothing is created for a rejected new path either.
        for path in ["new/", "new/.", "ns/./new"] {
            let work_dir = data.work_dir().write().await;
            assert!(work_dir.validate_path_for_insert(path, false).is_err());
        }
        assert!(!tmp_work_dir.path().join("new").exists());
        assert!(!tmp_work_dir.path().join("ns/new").exists());
    }

    #[tokio::test]
    async fn test_save_graphs_to_work_dir() {
        let tmp_work_dir = tempfile::tempdir().unwrap();

        let graph = Graph::new();
        graph.add_metadata([("name", "test_g")]).unwrap();
        graph
            .add_edge(0, 1, 2, [("name", "test_e1")], None)
            .unwrap();
        graph
            .add_edge(0, 1, 3, [("name", "test_e2")], None)
            .unwrap();

        let graph: MaterializedGraph = graph.into();

        let mut graphs = HashMap::new();

        graphs.insert("test_g".to_string(), graph);
        let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

        save_graphs_to_work_dir(&data, &graphs).await.unwrap();

        for graph in graphs.keys() {
            assert!(
                data.get_graph_unchecked(graph).await.is_ok(),
                "could not get {graph}"
            )
        }
    }

    fn write_graph(work_dir: &Path, name: &str) {
        let graph = Graph::new();
        graph.add_edge(0, 1, 2, NO_PROPS, None).unwrap();
        let path = work_dir.join(name);
        fs::create_dir_all(&path).unwrap();
        graph.encode(&path).unwrap();
    }

    async fn create_graph(data: &Data, name: &str) -> Result<(), InsertionError> {
        let work_dir = data.work_dir().write().await;
        let folder = work_dir.clone().validate_path_for_insert(name, false)?;
        drop(work_dir);
        data.insert_graph(folder, Graph::new().into()).await
    }

    /// A crash in `delete_graph` after the folder is removed leaves a marker naming a missing
    /// folder. It is cleared on the next lookup, and reads and creates work.
    #[tokio::test]
    async fn test_marker_for_a_deleted_graph_is_cleared() {
        for (folder, deleted) in [("", "g"), ("ns", "ns/g")] {
            let tmp = tempfile::tempdir().unwrap();
            let work_dir = tmp.path();
            for name in ["keep", "ns/nested", deleted] {
                write_graph(work_dir, name);
            }
            mark_dirty(&work_dir.join(deleted)).unwrap();
            fs::remove_dir_all(work_dir.join(deleted)).unwrap();

            let data = Data::new(work_dir, &Default::default(), Default::default());
            for name in ["keep", "ns/nested"] {
                data.get_graph_for_test(name).await.unwrap();
            }
            assert!(!work_dir.join(folder).join(DIRTY_DIRECTORY).exists());
            create_graph(&data, deleted).await.unwrap();
            create_graph(&data, "ns/h").await.unwrap();
            assert_eq!(data.get_all_graph_folders().await.count(), 4);
        }
    }

    /// A crash in `create_namespace` after the marker is written leaves it naming a folder that
    /// was never made. It is cleared on the next lookup, and the namespace can then be created.
    #[tokio::test]
    async fn test_marker_for_a_namespace_never_created_is_cleared() {
        let tmp = tempfile::tempdir().unwrap();
        let work_dir = tmp.path();
        write_graph(work_dir, "keep");
        mark_dirty(&work_dir.join("ns")).unwrap();

        let data = Data::new(work_dir, &Default::default(), Default::default());
        data.get_graph_for_test("keep").await.unwrap();
        assert!(!work_dir.join(DIRTY_DIRECTORY).exists());
        data.create_namespace("ns/inner").await.unwrap();
        data.get_namespace("ns/inner").await.unwrap();
        create_graph(&data, "ns/inner/g").await.unwrap();
    }

    /// While `deleteGraph` waits for a query still reading the graph, the server keeps answering
    /// queries on other graphs.
    // Holding TEST_SERIAL across awaits serialises tests that block the process-global pools.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn deleting_a_graph_in_use_does_not_stall_queries_on_other_graphs() {
        async fn gql(port: u16, query: &str) -> serde_json::Value {
            reqwest::Client::new()
                .post(format!("http://localhost:{port}/"))
                .json(&serde_json::json!({ "query": query }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
        }
        const OTHER: &str = r#"{ graph(path: "other") { countNodes } }"#;
        const WRITE: &str =
            r#"{ updateGraph(path: "other") { addNode(time: 1, name: 7) { success } } }"#;

        let _serial = crate::rayon::TEST_SERIAL.lock();
        let work_dir = tempfile::tempdir().unwrap();
        // Two nodes a segment, so flushing "g" takes more jobs than there are compute threads.
        let args = Args::default().with_max_node_page_len(2);
        let server = GraphServer::new(work_dir.path().to_path_buf(), None, args.clone()).unwrap();
        let data = server.data().clone();
        let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
        for (name, nodes) in [("g", 4 * threads as u64), ("other", 1)] {
            // "g" gets the small segments in every build; the others are laid out on insert.
            let graph = if name == "g" {
                Graph::new_with_config(args.clone()).unwrap()
            } else {
                Graph::new()
            };
            for node in 0..nodes {
                graph.add_node(0, node, NO_PROPS, None, None).unwrap();
            }
            let folder = data
                .work_dir()
                .write()
                .await
                .validate_path_for_insert(name, false)
                .unwrap();
            data.insert_graph(folder, graph.into()).await.unwrap();
        }
        let running = server.start_with_port(0).await.unwrap();
        let port = running.port();
        assert_eq!(gql(port, OTHER).await["data"]["graph"]["countNodes"], 1);

        // Stands in for a long query on "g": every segment read-locked.
        let reading = data
            .get_graph_for_test("g")
            .await
            .unwrap()
            .graph()
            .core_graph()
            .lock();
        let deleting =
            tokio::spawn(async move { gql(port, r#"mutation { deleteGraph(path: "g") }"#).await });
        sleep(Duration::from_millis(500)).await;
        let other = tokio::time::timeout(Duration::from_secs(10), gql(port, OTHER))
            .await
            .expect("a query on another graph waited for the delete");
        assert_eq!(other["data"]["graph"]["countNodes"], 1);
        let write = tokio::time::timeout(Duration::from_secs(10), gql(port, WRITE))
            .await
            .expect("a write to another graph waited for the delete");
        assert_eq!(write["data"]["updateGraph"]["addNode"]["success"], true);
        assert!(
            !deleting.is_finished(),
            "the delete did not wait for the reader"
        );

        drop(reading);
        let deleted = tokio::time::timeout(Duration::from_secs(30), deleting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(deleted["data"]["deleteGraph"], true);
        // "other" was written to: flush it while its folder exists, as the server still holds it
        // when the work dir is removed.
        let flushed = gql(port, r#"mutation { flush(graphPath: "other") }"#).await;
        assert_eq!(flushed["data"]["flush"], true);
        running.stop().await;
    }

    /// Deleting a graph waits for its last other handle, and finishes once that is dropped. It
    /// waits without the work dir lock, so a graph that is not in the cache still loads.
    #[tokio::test]
    async fn a_delete_finishes_once_the_last_other_handle_drops() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert("g", false)
            .unwrap();
        data.insert_graph(folder, Graph::new().into())
            .await
            .unwrap();
        create_graph_folder(&tmp_work_dir.path().join("cold"));
        let held = data.get_graph_for_test("g").await.unwrap();

        let deleting = tokio::spawn({
            let data = data.clone();
            async move { data.delete_graph("g").await }
        });
        sleep(Duration::from_millis(200)).await;
        tokio::time::timeout(Duration::from_secs(10), data.get_graph_for_test("cold"))
            .await
            .expect("loading another graph waited for the delete")
            .unwrap();
        assert!(
            !deleting.is_finished(),
            "the delete did not wait for the handle"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(10), deleting)
            .await
            .expect("the delete never resumed after the handle dropped")
            .unwrap()
            .unwrap();
    }

    /// After remote-style mutations, an explicit persist must rewrite the
    /// metadata sidecar so cache-miss namespace listings report true counts.
    #[tokio::test]
    async fn test_persist_refreshes_metadata_sidecar_counts() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

        // A fresh empty graph — its sidecar starts at 0 nodes / 0 edges.
        let path = "people";
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert(path, false)
            .unwrap();
        let empty: MaterializedGraph = Graph::new().into();
        data.insert_graph(folder, empty).await.unwrap();

        // Remote-style mutations against the resident graph, without touching the sidecar.
        let graph = data.get_graph_for_test(path).await.unwrap();
        graph.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
        graph.add_node(0, "c", NO_PROPS, None, None).unwrap();
        graph.set_dirty(true);

        graph.persist().unwrap();

        // The persisted sidecar (what cache-miss listings read) must reflect the writes.
        let read_folder =
            ExistingGraphFolder::try_from(data.work_dir().read().await.into(), path).unwrap();
        let graph_meta = read_folder.graph_folder().read_graph_meta().unwrap();
        assert_eq!(
            graph_meta.meta.node_count, 3,
            "sidecar node_count stale after persist"
        );
        assert_eq!(
            graph_meta.meta.edge_count, 1,
            "sidecar edge_count stale after persist"
        );
    }

    /// Eviction (here via `flush_and_clear`) must also persist true counts —
    /// regression guard now that eviction and explicit flush share `persist`.
    #[tokio::test]
    async fn test_eviction_persists_metadata_sidecar_counts() {
        let tmp_work_dir = tempfile::tempdir().unwrap();
        let data = Data::new(tmp_work_dir.path(), &Default::default(), Default::default());

        let path = "people";
        let folder = data
            .work_dir()
            .write()
            .await
            .validate_path_for_insert(path, false)
            .unwrap();
        let empty: MaterializedGraph = Graph::new().into();
        data.insert_graph(folder, empty).await.unwrap();

        let graph = data.get_graph_for_test(path).await.unwrap();
        graph.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
        graph.set_dirty(true);
        drop(graph);

        data.inner.cache.flush_and_clear();

        let read_folder =
            ExistingGraphFolder::try_from(data.work_dir().read().await.into(), path).unwrap();
        let graph_meta = read_folder.graph_folder().read_graph_meta().unwrap();
        assert_eq!(
            graph_meta.meta.node_count, 2,
            "sidecar node_count stale after eviction"
        );
        assert_eq!(
            graph_meta.meta.edge_count, 1,
            "sidecar edge_count stale after eviction"
        );
    }

    /// A vectorise that fails partway must not leave the graph without vectors, and the caller
    /// has to be told: returning success while quietly dropping the index is how a live index
    /// disappears with nothing in the response to explain it.
    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_failed_vectorise_reports_and_keeps_the_index() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        fn template(prefix: &str) -> DocumentTemplate {
            DocumentTemplate {
                node_template: Some(format!("{prefix} {{{{ properties.doc }}}}")),
                edge_template: None,
            }
        }

        let tmp_work_dir = tempfile::tempdir().unwrap();
        let port = 1751;
        let name = "failing_vg";

        let graph = Graph::new();
        for node in ["alice", "bob"] {
            graph
                .add_node(0, node, [("doc", node.to_string())], None, None)
                .unwrap();
        }
        graph.encode(tmp_work_dir.path().join(name)).unwrap();

        let configs = AppConfigBuilder::new().build();
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
        let embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into())
            .await
            .unwrap();
        data.vectorise_folder(name, &template("first"), model.clone())
            .await
            .unwrap();
        assert_eq!(
            search_hits(&data, name, "first alice").await,
            2,
            "the first vectorise should have indexed both nodes"
        );

        // the model is already resolved, so the failure lands on the embedding calls that the
        // vectorise itself makes rather than on setting the model up
        embedding_server.stop().await;

        let result = data
            .vectorise_folder(name, &template("second"), model)
            .await;
        assert!(
            result.is_err(),
            "a vectorise that could not embed must report the failure"
        );

        let graph = data.get_graph_unchecked(name).await.unwrap();
        assert!(
            graph.vectors().is_some(),
            "the graph must keep the vectors it had before the failed vectorise"
        );
        assert_eq!(
            search_hits(&data, name, "first alice").await,
            2,
            "the previous index must still answer after a failed vectorise"
        );
    }

    /// Number of documents a similarity search returns for `text`.
    #[cfg(feature = "vectors")]
    async fn search_hits(data: &Data, path: &str, text: &str) -> usize {
        let graph = data.get_graph_unchecked(path).await.unwrap();
        let vectors = graph.vectors().expect("graph has no vectors");
        let embedding = vectors.embed_text(text).await.unwrap();
        vectors
            .nodes_by_similarity(&embedding, 10, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap()
            .len()
    }

    /// Vectorising has to work on a graph whose index was loaded from disk by an earlier read,
    /// which is what a restarted server does: something reads the graph, and only then does the
    /// client re-vectorise it.
    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_vectorise_after_reading_a_reloaded_graph() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        let tmp_work_dir = tempfile::tempdir().unwrap();
        let port = 1750;
        let name = "reloaded_vg";

        let graph = Graph::new();
        graph
            .add_node(0, name, [("doc", name.to_string())], None, None)
            .unwrap();
        graph.encode(tmp_work_dir.path().join(name)).unwrap();

        let configs = AppConfigBuilder::new().build();
        let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let template = DocumentTemplate {
            node_template: Some("{{ properties.doc }}".to_owned()),
            edge_template: None,
        };
        let embeddings = OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}"));

        // first server: builds and persists the index, then goes away
        {
            let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
            let model = data
                .inner
                .vector_cache
                .resolve()
                .await
                .unwrap()
                .openai(embeddings.clone().into())
                .await
                .unwrap();
            data.vectorise_folder(name, &template, model).await.unwrap();
        }

        // second server: the read loads the persisted index before anything else touches the
        // embedding cache, and the re-vectorise afterwards must still work
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
        assert!(
            data.get_graph_unchecked(name)
                .await
                .unwrap()
                .vectors()
                .is_some(),
            "the persisted index should be loaded with the graph"
        );

        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(embeddings.into())
            .await
            .unwrap();
        data.vectorise_folder(name, &template, model).await.unwrap();

        let graph = data.get_graph_unchecked(name).await.unwrap();
        let vectors = graph
            .vectors()
            .expect("the graph should still have vectors after re-vectorising");
        let embedding = vectors.embed_text(name).await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 1, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert!(!docs.is_empty(), "index is empty after re-vectorising");
    }

    /// A vectorised graph that gets evicted has to come back with a working index when it is
    /// next read, because the vectors are reloaded from disk by a different code path than the
    /// one that built them.
    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_eviction_reloads_vectorised_graph() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        let tmp_work_dir = tempfile::tempdir().unwrap();
        let port = 1749;

        for name in ["test_vg", "test_vg2"] {
            let graph = Graph::new();
            graph
                .add_node(0, name, [("doc", name.to_string())], None, None)
                .unwrap();
            graph.encode(tmp_work_dir.path().join(name)).unwrap();
        }

        // capacity 1: reading either graph evicts the other, so the second read of each is a
        // reload from disk
        let configs = AppConfigBuilder::new().with_cache_capacity(1).build();
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

        let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let template = DocumentTemplate {
            node_template: Some("{{ properties.doc }}".to_owned()),
            edge_template: None,
        };
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into())
            .await
            .unwrap();

        for name in ["test_vg", "test_vg2"] {
            data.vectorise_folder(name, &template, model.clone())
                .await
                .unwrap();
        }

        // two passes: the first evicts what vectorising left cached, the second reads graphs
        // that can only have come back from disk
        for pass in 0..2 {
            for name in ["test_vg", "test_vg2"] {
                let graph = data.get_graph_unchecked(name).await.unwrap();
                let vectors = graph
                    .vectors()
                    .unwrap_or_else(|| panic!("pass {pass}: {name} came back without vectors"));
                let embedding = vectors.embed_text(name).await.unwrap();
                let docs = vectors
                    .nodes_by_similarity(&embedding, 1, None)
                    .execute()
                    .await
                    .unwrap()
                    .get_documents()
                    .await
                    .unwrap();
                assert!(
                    !docs.is_empty(),
                    "pass {pass}: {name} reloaded with an empty index"
                );
                // the graph has to be dropped for the cache to be allowed to evict it
                drop(graph);
                assert_eq!(
                    data.inner.cache.iter().count(),
                    1,
                    "pass {pass}: cache should hold only {name}, so the next read reloads"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_eviction() {
        let tmp_work_dir = tempfile::tempdir().unwrap();

        let graph = Graph::new();
        graph
            .add_edge(0, 1, 2, [("name", "test_e1")], None)
            .unwrap();
        graph
            .add_edge(0, 1, 3, [("name", "test_e2")], None)
            .unwrap();

        graph.encode(tmp_work_dir.path().join("test_g")).unwrap();
        graph.encode(tmp_work_dir.path().join("test_g2")).unwrap();

        let configs = AppConfigBuilder::new().with_cache_capacity(1).build();

        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

        assert!(!data.inner.cache.contains_key("test_g"));
        assert!(!data.inner.cache.contains_key("test_g2"));

        // Test size based eviction
        data.get_graph_unchecked("test_g2").await.unwrap();
        assert!(data.inner.cache.contains_key("test_g2"));
        assert!(!data.inner.cache.contains_key("test_g"));

        data.get_graph_unchecked("test_g").await.unwrap(); // wait for any eviction
        assert_eq!(data.inner.cache.iter().count(), 1);
    }

    #[tokio::test]
    async fn test_get_graph_paths() {
        let temp_dir = tempfile::tempdir().unwrap();
        let work_dir = temp_dir.path();

        let g0_path = work_dir.join("g0");
        let g1_path = work_dir.join("g1");
        let g2_path = work_dir.join("shivam/investigations/2024-12-22/g2");
        let g3_path = work_dir.join("shivam/investigations/g3.with.dots"); // Graph
        let g4_path = work_dir.join("shivam/investigations/g4"); // Disk graph dir
        let g5_path = work_dir.join("shivam/investigations/g5"); // Empty dir
        let g6_path = work_dir.join("shivam/investigations/g6"); // File that is not a graph
        let g7_path = work_dir.join(".graph"); // Invalid hidden path

        // Users can create graphs with the names of marker files,
        // but the server should not confuse the parent dir as a graph.
        let g8_raph_path = work_dir.join("test/reserved/raph.json");
        let g8_dirty_path = work_dir.join("test/reserved/dirty.json");
        let g8_meta_path = work_dir.join("test/reserved/meta.json");

        create_graph_folder(&g0_path);
        create_graph_folder(&g1_path);
        create_graph_folder(&g2_path);
        create_graph_folder(&g3_path);
        create_graph_folder(&g4_path);
        create_graph_folder(&g7_path);
        create_graph_folder(&g8_raph_path);
        create_graph_folder(&g8_dirty_path);
        create_graph_folder(&g8_meta_path);

        // Empty, non-graph folder
        fs::create_dir_all(&g5_path).unwrap();

        // Simulate non-graph folder with random files
        fs::create_dir_all(&g6_path).unwrap();
        fs::write(g6_path.join("random-file"), "some-random-content").unwrap();

        let configs = AppConfigBuilder::new().with_cache_capacity(1).build();

        let data = Data::new(work_dir, &configs, Default::default());

        let paths = data
            .get_all_graph_folders()
            .await
            .map(|folder| folder.folder.root().to_path_buf())
            .collect_vec();

        assert_eq!(paths.len(), 8);
        assert!(paths.contains(&g0_path));
        assert!(paths.contains(&g1_path));
        assert!(paths.contains(&g2_path));
        assert!(paths.contains(&g3_path));
        assert!(paths.contains(&g4_path));
        assert!(paths.contains(&g8_raph_path));
        assert!(paths.contains(&g8_dirty_path));
        assert!(paths.contains(&g8_meta_path));

        assert!(!paths.contains(&g5_path)); // Empty folder is ignored
        assert!(!paths.contains(&g6_path)); // Non-graph folder is ignored
        assert!(!paths.contains(&g7_path)); // Hidden path is ignored

        assert!(data
            .get_graph_unchecked("shivam/investigations/2024-12-22/g2")
            .await
            .is_ok());
        assert!(data
            .get_graph_unchecked("test/reserved/raph.json")
            .await
            .is_ok());
        assert!(data
            .get_graph_unchecked("test/reserved/dirty.json")
            .await
            .is_ok());
        assert!(data
            .get_graph_unchecked("test/reserved/meta.json")
            .await
            .is_ok());

        for path in [
            "some/random/path",
            ".graph",
            // Cannot load internal directories as graphs.
            "shivam/investigations/g4/raph.json",
            "shivam/investigations/g4/data0/meta.json",
            "shivam/investigations/g4/data0/graph0",
        ] {
            assert!(data.get_graph_unchecked(path).await.is_err());
        }
    }

    #[tokio::test]
    async fn test_drop_skips_write_when_graph_is_not_dirty() {
        let tmp_work_dir = tempfile::tempdir().unwrap();

        // Create two graphs and save them to disk
        let graph1 = Graph::new();
        graph1
            .add_edge(0, 1, 2, [("name", "test_e1")], None)
            .unwrap();
        graph1
            .add_edge(0, 1, 3, [("name", "test_e2")], None)
            .unwrap();

        let graph2 = Graph::new();
        graph2
            .add_edge(0, 2, 3, [("name", "test_e3")], None)
            .unwrap();
        graph2
            .add_edge(0, 2, 4, [("name", "test_e4")], None)
            .unwrap();

        let graph1_path = tmp_work_dir.path().join("test_graph1");
        let graph2_path = tmp_work_dir.path().join("test_graph2");
        graph1.encode(&graph1_path).unwrap();
        graph2.encode(&graph2_path).unwrap();

        // Record modification times before any operations
        let graph1_metadata = fs::metadata(&graph1_path).unwrap();
        let graph2_metadata = fs::metadata(&graph2_path).unwrap();
        let graph1_original_time = graph1_metadata.modified().unwrap();
        let graph2_original_time = graph2_metadata.modified().unwrap();

        let configs = AppConfigBuilder::new().with_cache_capacity(10).build();

        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

        let loaded_graph1 = data.get_graph_unchecked("test_graph1").await.unwrap();
        let loaded_graph2 = data.get_graph_unchecked("test_graph2").await.unwrap();

        // TODO: This test doesn't work with disk storage right now, make sure modification dates actually update correctly!
        if loaded_graph1.graph().disk_storage_path().is_some() {
            assert!(
                !loaded_graph1.is_dirty(),
                "Graph1 should not be dirty when loaded from disk"
            );
            assert!(
                !loaded_graph2.is_dirty(),
                "Graph2 should not be dirty when loaded from disk"
            );

            // Modify only graph1 to make it dirty
            loaded_graph1.set_dirty(true);
            assert!(
                loaded_graph1.is_dirty(),
                "Graph1 should be dirty after modification"
            );

            // Drop the Data instance - this should trigger serialization
            drop(data);

            // Check modification times after drop
            let graph1_metadata_after = fs::metadata(&graph1_path).unwrap();
            let graph2_metadata_after = fs::metadata(&graph2_path).unwrap();
            let graph1_modified_time = graph1_metadata_after.modified().unwrap();
            let graph2_modified_time = graph2_metadata_after.modified().unwrap();

            // Graph1 (dirty) modification time should be different
            assert_ne!(
                graph1_original_time, graph1_modified_time,
                "Graph1 (dirty) should have been written to disk on drop"
            );

            // Graph2 (not dirty) modification time should be the same
            assert_eq!(
                graph2_original_time, graph2_modified_time,
                "Graph2 (not dirty) should not have been written to disk on drop"
            );
        }
    }

    #[tokio::test]
    async fn test_eviction_skips_write_when_graph_is_not_dirty() {
        let tmp_work_dir = tempfile::tempdir().unwrap();

        // Create two graphs and save them to disk
        let graph1 = Graph::new();
        graph1
            .add_edge(0, 1, 2, [("name", "test_e1")], None)
            .unwrap();
        graph1
            .add_edge(0, 1, 3, [("name", "test_e2")], None)
            .unwrap();

        let graph2 = Graph::new();
        graph2
            .add_edge(0, 2, 3, [("name", "test_e3")], None)
            .unwrap();
        graph2
            .add_edge(0, 2, 4, [("name", "test_e4")], None)
            .unwrap();

        let graph1_path = tmp_work_dir.path().join("test_graph1");
        let graph2_path = tmp_work_dir.path().join("test_graph2");
        graph1.encode(&graph1_path).unwrap();
        graph2.encode(&graph2_path).unwrap();

        // Record modification times before any operations
        let graph1_metadata = fs::metadata(&graph1_path).unwrap();
        let graph2_metadata = fs::metadata(&graph2_path).unwrap();
        let graph1_original_time = graph1_metadata.modified().unwrap();
        let graph2_original_time = graph2_metadata.modified().unwrap();

        // Create cache with time to idle 3 seconds to force eviction
        let configs = AppConfigBuilder::new().with_cache_capacity(10).build();

        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());

        // Load first graph
        let loaded_graph1 = data.get_graph_unchecked("test_graph1").await.unwrap();
        assert!(
            !loaded_graph1.is_dirty(),
            "Graph1 should not be dirty when loaded from disk"
        );

        // Modify graph1 to make it dirty
        loaded_graph1.set_dirty(true);
        assert!(
            loaded_graph1.is_dirty(),
            "Graph1 should be dirty after modification"
        );

        // Load second graph
        println!("Loading second graph");
        let loaded_graph2 = data.get_graph_unchecked("test_graph2").await.unwrap();
        assert!(
            !loaded_graph2.is_dirty(),
            "Graph2 should not be dirty when loaded from disk"
        );

        // Sleep to trigger eviction
        sleep(Duration::from_secs(3)).await;

        // TODO: This test doesn't work with disk storage right now, make sure modification dates actually update correctly!
        if loaded_graph1.graph().disk_storage_path().is_some() {
            // Check modification times after eviction
            let graph1_metadata_after = fs::metadata(&graph1_path).unwrap();
            let graph2_metadata_after = fs::metadata(&graph2_path).unwrap();
            let graph1_modified_time = graph1_metadata_after.modified().unwrap();
            let graph2_modified_time = graph2_metadata_after.modified().unwrap();

            // Graph1 (dirty) modification time should be different
            assert_ne!(
                graph1_original_time, graph1_modified_time,
                "Graph1 (dirty) should have been written to disk on eviction"
            );

            // Graph2 (not dirty) modification time should be the same
            assert_eq!(
                graph2_original_time, graph2_modified_time,
                "Graph2 (not dirty) should not have been written to disk on eviction"
            );
        }
    }

    fn read_only_data(work_dir: &Path, capacity: u64) -> Data {
        let config = AppConfigBuilder::new()
            .with_cache_read_only(true)
            .with_cache_capacity(capacity)
            .build();
        Data::new(work_dir, &config, Default::default())
    }

    fn cached_versions(data: &Data, path: &str) -> Vec<u32> {
        data.inner
            .cache
            .iter()
            .filter_map(|((p, v), _)| v.filter(|_| p == path))
            .sorted()
            .collect()
    }

    #[tokio::test]
    async fn old_version_is_a_cache_entry() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 3, 3);
        let data = read_only_data(tmp.path(), 8);

        let old = data.get_graph_version("g", Some(1)).await.unwrap();
        assert_eq!(old.folder().version(), 1);
        assert_eq!(old.graph().count_nodes(), 11);
        assert_eq!(cached_versions(&data, "g"), [1]);

        let active = data.get_graph_version("g", Some(3)).await.unwrap();
        let unversioned = data.get_graph_for_test("g").await.unwrap();
        assert_eq!(active.folder().version(), 3);
        // The active entry is served, never a second handle under (g, Some(3)).
        assert_eq!(unversioned.ref_count(), 3);
        assert_eq!(cached_versions(&data, "g"), [1]);

        assert!(matches!(
            data.get_graph_version("g", Some(9)).await,
            Err(GQLError::GraphError(GraphError::GraphFolder(
                GraphFolderError::VersionNotFound(9)
            )))
        ));
    }

    #[tokio::test]
    async fn read_only_swap_does_not_wait_for_readers() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 1, 0);
        let data = read_only_data(tmp.path(), 8);

        let held = data.get_graph_for_test("g").await.unwrap();
        let view = held.graph().clone().into_dynamic();
        timeout(Duration::from_secs(2), data.set_active_version("g", 1))
            .await
            .expect("a read-only swap must not wait for readers")
            .unwrap();

        assert_eq!(view.count_nodes(), 10);
        assert_eq!(held.graph().count_nodes(), 10);
        let active = data.get_graph_for_test("g").await.unwrap();
        assert_eq!(active.graph().count_nodes(), 11);
    }

    #[tokio::test]
    async fn rollback_to_any_version() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        // Version 4 is finished inactive and newer than the others.
        write_versions(&root, 4, 3);
        let data = read_only_data(tmp.path(), 8);

        for version in [0, 2, 0, 1, 4] {
            data.set_active_version("g", version).await.unwrap();
            let served = data.get_graph_for_test("g").await.unwrap();
            assert_eq!(served.graph().count_nodes(), 10 + version as usize);
            assert_eq!(served.folder().version(), version);
            assert_eq!(root.active_version().unwrap(), version);
        }
    }

    #[tokio::test]
    async fn a_read_hold_serves_reads_while_writes_follow_the_active_version() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        write_versions(&root, 2, 1);
        let data = read_only_data(tmp.path(), 8);
        let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
        let answer = hold.clone();
        data.work_dir().set_read_hold(move |path, _| {
            assert_eq!(path, "g");
            *answer.lock()
        });

        data.set_active_version("g", 2).await.unwrap();
        let read = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(read.folder().version(), 1);
        let active = data.get_graph_unchecked("g").await.unwrap();
        assert_eq!(active.folder().version(), 2);
        assert_eq!(root.active_version().unwrap(), 2);
        drop((read, active));

        *hold.lock() = None;
        let read = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(read.folder().version(), 2);
        drop(read);

        *hold.lock() = Some(ReadHold::Hidden);
        for version in [None, Some(0)] {
            assert!(matches!(
                data.get_graph_version("g", version).await,
                Err(GQLError::Validation(
                    PathValidationError::GraphNotExistsError(_)
                ))
            ));
        }
        data.set_active_version("g", 0).await.unwrap();
        assert_eq!(root.active_version().unwrap(), 0);
        data.delete_graph("g").await.unwrap();
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn update_graph_reads_what_a_read_hold_gives() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 2, 2);
        let data = read_only_data(tmp.path(), 8);
        let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
        let answer = hold.clone();
        data.work_dir().set_read_hold(move |_, _| *answer.lock());
        let schema = App::create_schema().data(data).finish().unwrap();
        let query = r#"{ updateGraph(path: "g") { graph { countNodes } } }"#;

        let read = run_query(&schema, query).await;
        assert!(read.errors.is_empty(), "{read:?}");
        let count = &read.data.into_json().unwrap()["updateGraph"]["graph"]["countNodes"];
        assert_eq!(count, 11);
        // node 11 is only in the active version 2
        let node = |id| {
            format!(r#"{{ updateGraph(path: "g") {{ node(name: {id}) {{ node {{ name }} }} }} }}"#)
        };
        let read = run_query(&schema, &node(10)).await;
        assert!(read.errors.is_empty(), "{read:?}");
        let read = run_query(&schema, &node(11)).await;
        assert!(!read.errors.is_empty(), "{read:?}");

        *hold.lock() = Some(ReadHold::Hidden);
        let read = run_query(&schema, query).await;
        assert!(!read.errors.is_empty(), "{read:?}");
    }

    #[tokio::test]
    async fn writable_graph_swap_unchanged() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 1, 0);
        let data = Data::new(
            tmp.path(),
            &AppConfigBuilder::new().build(),
            Default::default(),
        );

        let held = data.get_graph_for_test("g").await.unwrap();
        let swapping = data.clone();
        let swap = tokio::spawn(async move { swapping.set_active_version("g", 1).await });
        sleep(Duration::from_millis(300)).await;
        assert!(!swap.is_finished(), "a writable swap waits for its readers");
        drop(held);
        timeout(Duration::from_secs(5), swap)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert!(matches!(
            data.get_graph_version("g", Some(0)).await,
            Err(GQLError::VersionUnsupported {
                version: 0,
                active: 1,
                ..
            })
        ));
        let active = data.get_graph_version("g", Some(1)).await.unwrap();
        assert_eq!(active.graph().count_nodes(), 11);
        let active = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(active.graph().count_nodes(), 11);
    }

    #[tokio::test]
    async fn delete_forgets_cached_versions() {
        let tmp = tempfile::tempdir().unwrap();
        let data = read_only_data(tmp.path(), 8);
        for path in ["g", "ns/g"] {
            let root = tmp.path().join(path);
            write_versions(&root, 1, 1);
            assert_eq!(
                data.get_graph_version(path, Some(0))
                    .await
                    .unwrap()
                    .graph()
                    .count_nodes(),
                10
            );
            assert_eq!(cached_versions(&data, path), [0]);

            if path == "g" {
                data.delete_graph(path).await.unwrap();
            } else {
                let namespace = data.get_namespace("ns").await.unwrap();
                let descendants = namespace.get_all_children().collect();
                data.delete_namespace(namespace, &descendants)
                    .await
                    .unwrap();
            }
            assert!(cached_versions(&data, path).is_empty());

            fs::create_dir_all(&root).unwrap();
            graph_with_nodes(20).encode(&root).unwrap();
            assert_eq!(
                data.get_graph_version(path, Some(0))
                    .await
                    .unwrap()
                    .graph()
                    .count_nodes(),
                20
            );
        }
    }

    #[tokio::test]
    async fn overwrite_removes_the_whole_previous_graph() {
        let tmp = tempfile::tempdir().unwrap();
        let data = read_only_data(tmp.path(), 8);
        for (overwrite, nodes) in [(false, 10), (true, 20)] {
            let folder = data
                .work_dir()
                .write()
                .await
                .validate_path_for_insert("g", overwrite)
                .unwrap();
            data.insert_graph(folder, graph_with_nodes(nodes).into())
                .await
                .unwrap();
        }

        let root = tmp.path().join("g");
        assert_eq!(root.all_versions().unwrap(), vec![1]);
        assert!(root.replaced().unwrap().is_none());
        assert!(data.get_graph_version("g", Some(0)).await.is_err());
        let graph = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(graph.graph().count_nodes(), 20);
    }

    #[tokio::test]
    async fn a_version_picker_numbers_a_new_graph_and_an_overwrite_or_refuses_them() {
        let tmp = tempfile::tempdir().unwrap();
        let data = read_only_data(tmp.path(), 8);
        let (refused, next) = (Arc::new(AtomicBool::new(false)), AtomicU32::new(7));
        let refusing = refused.clone();
        data.work_dir().set_version_picker(move |_| {
            if refusing.load(Ordering::Acquire) {
                return Err(io::Error::other("no number for this graph"));
            }
            Ok(next.fetch_add(1, Ordering::AcqRel))
        });
        let root = tmp.path().join("g");
        for version in [7, 8] {
            let work_dir = data.work_dir().write().await;
            let folder = work_dir.validate_path_for_insert("g", true).unwrap();
            let inserted = data.insert_graph(folder, graph_with_nodes(10).into());
            inserted.await.unwrap();
            assert_eq!(root.all_versions().unwrap(), vec![version]);
        }

        refused.store(true, Ordering::Release);
        for path in ["g", "new"] {
            let work_dir = data.work_dir().write().await;
            let error = work_dir.validate_path_for_insert(path, true);
            let error = error.unwrap_err().to_string();
            assert!(error.contains("no number for this graph"), "{error}");
            assert!(!error.contains("corrupted"), "{error}");
        }
        assert_eq!(root.all_versions().unwrap(), vec![8]);
        assert!(!root.join(DIRTY_PATH).exists());
        assert!(!tmp.path().join("new").exists());
    }

    /// Overwrites the graph at `path` with one of `nodes` nodes, sent as a graph or as bytes.
    pub(crate) async fn overwrite(data: &Data, path: &str, nodes: u64, as_bytes: bool) {
        let work_dir = data.work_dir().write().await;
        let folder = work_dir.validate_path_for_insert(path, true).unwrap();
        if !as_bytes {
            let graph = graph_with_nodes(nodes).into();
            return data.insert_graph(folder, graph).await.unwrap();
        }
        let encoded = tempfile::tempdir().unwrap();
        graph_with_nodes(nodes).encode(encoded.path()).unwrap();
        let mut bytes = Cursor::new(Vec::new());
        let zipped = GraphFolder::from(encoded.path()).zip_from_folder(&mut bytes);
        zipped.unwrap();
        bytes.set_position(0);
        data.insert_graph_as_bytes(folder, bytes).await.unwrap();
    }

    /// A read-only graph "g" at versions 0 to 2, 1 active and held for readers, that overwrites
    /// keep. Returns the hold, to change.
    pub(crate) fn kept_on_overwrite(
        work_dir: &Path,
    ) -> (Data, Arc<parking_lot::Mutex<Option<ReadHold>>>) {
        write_versions(&work_dir.join("g"), 2, 1);
        let data = read_only_data(work_dir, 8);
        data.work_dir().set_overwrite_keep(|path| {
            assert_eq!(path, "g");
            Ok(Some(1))
        });
        let hold = Arc::new(parking_lot::Mutex::new(Some(ReadHold::At(1))));
        let answer = hold.clone();
        data.work_dir().set_read_hold(move |_, _| *answer.lock());
        (data, hold)
    }

    #[tokio::test]
    async fn an_overwrite_keeps_the_version_the_hook_names_until_it_is_resolved() {
        for as_bytes in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("g");
            let (data, hold) = kept_on_overwrite(tmp.path());

            overwrite(&data, "g", 20, as_bytes).await;
            assert_eq!(root.all_versions().unwrap(), [1, 3]);
            assert_eq!(root.active_version().unwrap(), 3);
            let held = data.get_graph_version("g", None).await.unwrap();
            assert_eq!(held.folder().version(), 1);
            assert_eq!(held.graph().count_nodes(), 11);
            drop(held);

            drop(data.get_graph_unchecked("g").await.unwrap());
            assert!(matches!(
                data.set_active_version("g", 1).await,
                Err(GQLError::GraphError(GraphError::GraphFolder(
                    GraphFolderError::VersionReplaced(1)
                )))
            ));
            let cached = data.get_cached_graph("g").await;
            assert_eq!(cached.expect("still cached").folder().version(), 3);
            assert_eq!(root.active_version().unwrap(), 3);

            *hold.lock() = None;
            let resolved = data.resolve_replaced("g", 1, Some(3), |listed| {
                assert_eq!(listed, [1, 3]);
                vec![1]
            });
            assert!(resolved.await.unwrap());
            assert_eq!(root.all_versions().unwrap(), [3]);
            assert!(root.replaced().unwrap().is_none());
            let again = data.resolve_replaced("g", 1, Some(3), |_| unreachable!());
            assert!(!again.await.unwrap());
            let read = data.get_graph_version("g", None).await.unwrap();
            assert_eq!(read.graph().count_nodes(), 20);
        }
    }

    #[tokio::test]
    async fn a_keep_hook_error_refuses_an_overwrite_and_is_not_asked_for_a_new_graph() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        write_versions(&root, 0, 0);
        let data = read_only_data(tmp.path(), 8);
        data.work_dir().set_overwrite_keep(|path| {
            assert_eq!(path, "g");
            Err(io::Error::other("an earlier overwrite is pending"))
        });
        let work_dir = data.work_dir().write().await;
        let error = work_dir.validate_path_for_insert("g", true).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("an earlier overwrite is pending"), "{error}");
        assert_eq!(root.all_versions().unwrap(), [0]);
        assert!(!root.join(DIRTY_PATH).exists());

        let work_dir = data.work_dir().write().await;
        let folder = work_dir.validate_path_for_insert("new", true).unwrap();
        let inserted = data.insert_graph(folder, graph_with_nodes(10).into());
        inserted.await.unwrap();
    }

    #[tokio::test]
    async fn an_overwrite_keeps_what_the_hook_names_as_it_finishes() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        write_versions(&root, 2, 1);
        let data = read_only_data(tmp.path(), 8);
        let asked = Arc::new(AtomicU32::new(0));
        let counted = asked.clone();
        data.work_dir().set_overwrite_keep(move |_| {
            // the version served moves from 1 to 2 during the build
            Ok(Some(counted.fetch_add(1, Ordering::AcqRel) + 1))
        });
        overwrite(&data, "g", 20, false).await;
        assert_eq!(asked.load(Ordering::Acquire), 2);
        assert_eq!(root.all_versions().unwrap(), [2, 3]);
    }

    #[tokio::test]
    async fn resolving_back_to_the_kept_version_undoes_an_overwrite_and_its_stages() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        let (data, _hold) = kept_on_overwrite(tmp.path());
        overwrite(&data, "g", 20, false).await;
        let staged = GraphFolder::from(&root).init_swap().unwrap();
        replace_graph_in_folder(&staged.data_path().unwrap(), graph_with_nodes(30)).unwrap();
        staged.finish_inactive().unwrap();
        assert_eq!(root.all_versions().unwrap(), [1, 3, 4]);
        drop(data.get_graph_unchecked("g").await.unwrap());

        let resolved = data.resolve_replaced("g", 1, Some(1), |_| vec![3, 4]);
        assert!(resolved.await.unwrap());
        assert_eq!(root.active_version().unwrap(), 1);
        assert_eq!(root.all_versions().unwrap(), [1]);
        assert!(root.replaced().unwrap().is_none());
        let active = data.get_graph_unchecked("g").await.unwrap();
        assert_eq!(active.folder().version(), 1);
        assert_eq!(active.graph().count_nodes(), 11);
    }

    #[tokio::test]
    async fn resolving_with_no_active_version_leaves_the_pointer_where_a_swap_moved_it() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        let (data, hold) = kept_on_overwrite(tmp.path());
        overwrite(&data, "g", 20, false).await;
        let reader = data.get_graph_version("g", None).await.unwrap();
        assert_eq!(reader.folder().version(), 1);
        *hold.lock() = None;
        let resolver = data.clone();
        let resolving =
            tokio::spawn(async move { resolver.resolve_replaced("g", 1, None, |_| vec![1]).await });
        // the resolve waits for the reader of 1 while a stage moves the pointer to 4
        sleep(Duration::from_millis(200)).await;
        let staged = GraphFolder::from(&root).init_swap().unwrap();
        replace_graph_in_folder(&staged.data_path().unwrap(), graph_with_nodes(30)).unwrap();
        staged.finish_inactive().unwrap();
        data.set_active_version("g", 4).await.unwrap();
        assert!(!resolving.is_finished());
        drop(reader);

        assert!(resolving.await.unwrap().unwrap());
        assert_eq!(root.active_version().unwrap(), 4);
        assert_eq!(root.all_versions().unwrap(), [3, 4]);
        assert!(root.replaced().unwrap().is_none());
    }

    #[tokio::test]
    async fn resolving_fails_rather_than_waits_while_a_stage_runs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        let (data, _hold) = kept_on_overwrite(tmp.path());
        overwrite(&data, "g", 20, false).await;
        // A stage holds the claim and the graph for as long as it runs.
        let claim = data.claim_stage("g").unwrap();
        let staged_from = data.get_graph_unchecked("g").await.unwrap();
        let resolving = data.resolve_replaced("g", 1, Some(1), |_| vec![3]);
        let resolved = timeout(Duration::from_secs(10), resolving).await;
        let error = resolved.expect("not waited for").unwrap_err().to_string();
        assert!(error.contains("stage already in progress"), "{error}");
        assert_eq!(root.all_versions().unwrap(), [1, 3]);
        assert!(root.replaced().unwrap().is_some());

        drop((claim, staged_from));
        let resolved = data.resolve_replaced("g", 1, Some(1), |_| vec![3]);
        assert!(resolved.await.unwrap());
        assert_eq!(root.all_versions().unwrap(), [1]);
    }

    #[tokio::test]
    async fn many_readers_many_versions_back_to_back_swaps() {
        const LAST: u32 = 11;
        const CAPACITY: usize = 4;
        const READERS: usize = 16;

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        write_versions(&root, LAST, 0);
        // Everything but the active pointer must stay unchanged.
        let version_files = || {
            let mut files = hash_files(&root);
            files.remove(&root.join(ROOT_RAPH_PATH));
            files
        };
        let before = version_files();
        let data = read_only_data(tmp.path(), CAPACITY as u64);
        let schema = App::create_schema()
            .extension(VersionsExtension)
            .data(data.clone())
            .finish()
            .unwrap();
        let held = data.get_graph_for_test("g").await.unwrap();

        let readers = (0..READERS)
            .map(|task| {
                let schema = schema.clone();
                tokio::spawn(async move {
                    for i in 0..40 {
                        let version = (task * 7 + i * 13) as u32 % (LAST + 1);
                        let query = if i % 2 == 0 {
                            format!(
                                r#"{{ graph(path: "g", version: {version}) {{ countNodes }} }}"#
                            )
                        } else {
                            r#"{ graph(path: "g") { countNodes } }"#.to_string()
                        };
                        let response = run_query(&schema, &query).await;
                        assert!(response.errors.is_empty(), "{:?}", response.errors);
                        let served = response.extensions["versions"].clone().into_json().unwrap()
                            ["g"]
                            .as_u64()
                            .unwrap();
                        if i % 2 == 0 {
                            assert_eq!(served, version as u64);
                        }
                        let nodes = response.data.into_json().unwrap()["graph"]["countNodes"]
                            .as_u64()
                            .unwrap();
                        assert_eq!(nodes, 10 + served);
                    }
                })
            })
            .collect_vec();

        let swapper = {
            let data = data.clone();
            tokio::spawn(async move {
                for i in 0..60u32 {
                    let version = (i * 5 + 3) % (LAST + 1);
                    timeout(
                        Duration::from_secs(2),
                        data.set_active_version("g", version),
                    )
                    .await
                    .expect("a read-only swap must not wait for readers")
                    .unwrap();
                }
            })
        };

        let sampler = {
            let data = data.clone();
            tokio::spawn(async move {
                loop {
                    // Entries in use are pinned, so in-flight readers can overshoot the capacity.
                    assert!(data.inner.cache.iter().count() <= CAPACITY + READERS);
                    sleep(Duration::from_millis(50)).await;
                }
            })
        };

        swapper.await.unwrap();
        for reader in readers {
            reader.await.unwrap();
        }
        assert!(!sampler.is_finished(), "the sampler failed");
        sampler.abort();
        assert_eq!(held.graph().count_nodes(), 10);
        drop(held);

        assert!(data.inner.cache.iter().count() <= CAPACITY);
        assert_eq!(version_files(), before);
    }

    #[tokio::test]
    async fn stage_lock_is_one_per_path() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("ns/g"), 0, 0);
        let data = read_only_data(tmp.path(), 8);

        let claim = data.claim_stage("ns/g").unwrap();
        let second = data.claim_stage("ns/g").unwrap_err();
        assert_eq!(second.to_string(), "stage already in progress");
        let swapped = run_query(
            &App::create_schema().data(data.clone()).finish().unwrap(),
            r#"mutation { setActiveVersion(graphPath: "ns/g", version: 0) }"#,
        )
        .await;
        assert!(
            swapped.errors[0]
                .message
                .contains("stage already in progress"),
            "{swapped:?}"
        );
        // The stage mutation claims before it loads the source.
        let schema = App::create_schema()
            .extension(VersionsExtension)
            .data(data.clone())
            .finish()
            .unwrap();
        let staged = run_query(
            &schema,
            r#"mutation { stage(graphPath: "ns/g", setActive: true) { version } }"#,
        )
        .await;
        assert!(
            staged.errors[0]
                .message
                .contains("stage already in progress"),
            "{staged:?}"
        );
        drop(claim);
        let claim = data.claim_stage("ns/g").unwrap();

        let namespace = data.get_namespace("ns").await.unwrap();
        let descendants = namespace.get_all_children().collect();
        let error = data
            .delete_namespace(namespace, &descendants)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stage already in progress"));
        assert!(tmp.path().join("ns/g").join(ROOT_RAPH_PATH).is_file());
        drop(descendants); // they hold the work dir read lock

        let replacing = data.clone();
        let replace =
            tokio::spawn(async move { drop(replacing.write_work_dir_replacing("ns/g").await) });
        sleep(Duration::from_millis(300)).await;
        assert!(
            !replace.is_finished(),
            "a delete or overwrite waits for the stage"
        );
        drop(claim);
        timeout(Duration::from_secs(5), replace)
            .await
            .unwrap()
            .unwrap();

        // A replace waiting for a reader holds no claim, so a stage is not refused meanwhile.
        let reader = data.get_graph_for_test("ns/g").await.unwrap();
        let replacing = data.clone();
        let replace =
            tokio::spawn(async move { drop(replacing.write_work_dir_replacing("ns/g").await) });
        sleep(Duration::from_millis(300)).await;
        assert!(!replace.is_finished(), "the replace waits for the reader");
        drop(data.claim_stage("ns/g").unwrap());
        drop(reader);
        timeout(Duration::from_secs(5), replace)
            .await
            .unwrap()
            .unwrap();

        // A gate that starts to refuse during the wait ends it, with the graph still in use.
        let refuse = Arc::new(AtomicBool::new(false));
        let refused = refuse.clone();
        data.work_dir().set_write_gate(move |_, _| {
            match refused.load(Ordering::Relaxed) {
                true => Err(WriteRefused::Unsupported),
                false => Ok(()),
            }
        });
        let reader = data.get_graph_for_test("ns/g").await.unwrap();
        let claim = data.claim_stage("ns/g").unwrap();
        let replacing = data.clone();
        let delete = tokio::spawn(async move { replacing.delete_graph_checked("ns/g").await });
        sleep(Duration::from_millis(300)).await;
        assert!(!delete.is_finished(), "the delete waits for the stage");
        refuse.store(true, Ordering::Relaxed);
        drop(claim);
        let deleted = timeout(Duration::from_secs(5), delete).await.unwrap();
        assert!(matches!(
            deleted.unwrap(),
            Err(GQLError::WriteUnsupported { .. })
        ));
        assert!(data.get_cached_graph("ns/g").await.is_some());
        let namespace = data.get_namespace("ns").await.unwrap();
        let descendants = namespace.get_all_children().collect();
        let deleted = data.delete_namespace(namespace, &descendants).await;
        assert!(matches!(deleted, Err(GQLError::WriteUnsupported { .. })));
        assert!(tmp.path().join("ns/g").join(ROOT_RAPH_PATH).is_file());
        drop(reader);
    }

    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn index_folder_rejects_a_swapped_graph() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 1, 0);
        let data = read_only_data(tmp.path(), 8);
        let port = 1768;
        let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into())
            .await
            .unwrap();
        let template = DocumentTemplate {
            node_template: Some("node".to_owned()),
            edge_template: None,
        };

        let swapping = data.clone();
        let result = data
            .index_folder("g", move |graph, path| async move {
                // The swap lands while version 0 is being indexed.
                swapping.set_active_version("g", 1).await.unwrap();
                Ok(graph.vectorise(model, template, Some(&path), true).await?)
            })
            .await;
        let error = result.expect_err("vectors of version 0 must not be attached");
        assert!(
            error.to_string().contains("simultaneous mutation"),
            "{error}"
        );

        let kept = data
            .inner
            .cache
            .get("g")
            .expect("the swapped-in entry is kept");
        assert_eq!(kept.folder().version(), 1);

        let active = data.get_graph_for_test("g").await.unwrap();
        assert_eq!(active.folder().version(), 1);
        assert!(active.vectors().is_none());
    }

    #[tokio::test]
    async fn a_graph_made_writable_serves_no_old_version() {
        let tmp = tempfile::tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 1, 1);
        let data = read_only_data(tmp.path(), 8);
        data.get_graph_version("g", Some(0)).await.unwrap();
        data.set_writable("g", true);
        assert!(matches!(
            data.get_graph_version("g", Some(0)).await,
            Err(GQLError::VersionUnsupported { version: 0, .. })
        ));
    }

    #[tokio::test]
    async fn set_writable_flips_a_served_graph_from_its_next_open() {
        let tmp = tempfile::tempdir().unwrap();
        create_graph_folder(&tmp.path().join("g"));
        let data = read_only_data(tmp.path(), 8);
        let version = data
            .get_graph_for_test("g")
            .await
            .unwrap()
            .folder()
            .version();
        let writable = |data: Data| async move {
            let served = data.get_graph_for_test("g").await.unwrap();
            let served = served.graph().clone().into_events().unwrap();
            served.add_node(1, 3, NO_PROPS, None, None).is_ok()
        };
        assert!(!writable(data.clone()).await);

        data.set_writable("g", true);
        assert!(
            !writable(data.clone()).await,
            "an open handle keeps its mode"
        );
        data.set_active_version("g", version).await.unwrap();
        assert!(writable(data.clone()).await);

        data.set_writable("g", false);
        data.set_active_version("g", version).await.unwrap();
        assert!(!writable(data.clone()).await);
        let served = data.get_graph_for_test("g").await.unwrap();
        assert_eq!(
            served.graph().count_nodes(),
            1,
            "the writable handle's write is kept"
        );
    }

    type Rule = fn(&str, GraphWrite) -> Result<(), WriteRefused>;

    /// Mutation root fields, each with a call and the path the gate is asked about (aliases included).
    const MUTATIONS: &[(&str, &str, &str)] = &[
        (
            "newGraph",
            r#"newGraph(path: "new", graphType: EVENT)"#,
            "new",
        ),
        ("deleteGraph", r#"deleteGraph(path: "g/")"#, "g"),
        (
            "moveGraph",
            r#"moveGraph(path: "g/", newPath: "moved")"#,
            "g",
        ),
        (
            "copyGraph",
            r#"copyGraph(path: "g", newPath: "copy")"#,
            "copy",
        ),
        (
            "uploadGraph",
            r#"uploadGraph(path: "up", graph: $file, overwrite: false)"#,
            "up",
        ),
        (
            "sendGraph",
            r#"sendGraph(path: "sent", graph: "", overwrite: false)"#,
            "sent",
        ),
        (
            "stage",
            r#"stage(graphPath: "g/.", setActive: true) { version }"#,
            "g",
        ),
        (
            "setActiveVersion",
            r#"setActiveVersion(graphPath: "g/", version: 0)"#,
            "g",
        ),
        (
            "createNamespace",
            r#"createNamespace(path: "newns")"#,
            "newns",
        ),
        ("deleteNamespace", r#"deleteNamespace(path: "ns")"#, "ns"),
        (
            "createSubgraph",
            r#"createSubgraph(parentPath: "g", nodes: ["a"], newPath: "sub", overwrite: false)"#,
            "sub",
        ),
        ("flush", r#"flush(graphPath: "g/")"#, "g"),
    ];

    /// `MutableGraph` fields, each with a call made through `updateGraph(path: "g")`.
    const UPDATES: &[(&str, &str)] = &[
        ("graph", "graph { countNodes }"),
        ("node", r#"node(name: "a") { success }"#),
        ("addNode", r#"addNode(time: 1, name: "b") { success }"#),
        (
            "createNode",
            r#"createNode(time: 1, name: "b") { success }"#,
        ),
        ("addNodes", r#"addNodes(nodes: [{name: "b"}])"#),
        ("edge", r#"edge(src: "a", dst: "b") { success }"#),
        (
            "addEdge",
            r#"addEdge(time: 1, src: "a", dst: "b") { success }"#,
        ),
        ("addEdges", r#"addEdges(edges: [{src: "a", dst: "b"}])"#),
        (
            "deleteEdge",
            r#"deleteEdge(time: 1, src: "a", dst: "b") { success }"#,
        ),
        (
            "addProperties",
            r#"addProperties(t: 1, properties: [{key: "k", value: {i64: 1}}])"#,
        ),
        (
            "addMetadata",
            r#"addMetadata(properties: [{key: "k", value: {i64: 1}}])"#,
        ),
        (
            "updateMetadata",
            r#"updateMetadata(properties: [{key: "k", value: {i64: 1}}])"#,
        ),
        ("flush", "flush"),
        ("buildPropertyIndex", "buildPropertyIndex"),
        ("indexedProperties", "indexedProperties"),
    ];

    async fn run_with_upload(schema: &Schema, query: &str) -> serde_json::Value {
        let mut request = Request::new(query).data(Access::Rw);
        if query.contains("$file") {
            let content = tempfile::tempfile().unwrap();
            let file = UploadValue {
                filename: "g".into(),
                content_type: None,
                content,
            };
            request = request.variables(Variables::from_json(serde_json::json!({ "file": null })));
            request.set_upload("variables.file", file);
        }
        serde_json::to_value(schema.execute(request).await).unwrap()
    }

    async fn field_names(schema: &Schema, type_name: &str) -> Vec<String> {
        let query = format!(r#"{{ __type(name: "{type_name}") {{ fields {{ name }} }} }}"#);
        let response = run_with_upload(schema, &query).await;
        let fields = response["data"]["__type"]["fields"].as_array().unwrap();
        let names = fields
            .iter()
            .map(|f| f["name"].as_str().unwrap().to_owned());
        names.sorted().collect()
    }

    #[tokio::test]
    async fn a_write_gate_is_asked_before_every_write_and_its_refusal_changes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let g = Graph::new();
        g.add_node(0, "a", NO_PROPS, None, None).unwrap();
        let graphs = [
            ("g", g.into()),
            ("dst", Graph::new().into()),
            ("ns/h", Graph::new().into()),
        ];
        let setup = setup_with_graphs(&graphs, tmp.path()).await;
        let (data, schema) = (setup.data, setup.schema);
        let refuse_all: Rule = |_, write| {
            Err(match write {
                GraphWrite::Update => WriteRefused::Elsewhere,
                GraphWrite::Other => WriteRefused::Unsupported,
            })
        };
        let rule = Arc::new(parking_lot::Mutex::new(refuse_all));
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (gate_rule, gate_calls) = (rule.clone(), calls.clone());
        data.work_dir().set_write_gate(move |path, write| {
            gate_calls.lock().push((path.to_owned(), write));
            (gate_rule.lock())(path, write)
        });
        let take_calls = || std::mem::take(&mut *calls.lock());
        let before = hash_files(tmp.path());

        // A new field fails here until it is listed.
        let listed = |names: Vec<&str>| names.into_iter().map(str::to_owned).sorted().collect_vec();
        let mutations = MUTATIONS.iter().map(|(name, ..)| *name).collect();
        assert_eq!(field_names(&schema, "MutRoot").await, listed(mutations));
        let updates = UPDATES.iter().map(|(name, _)| *name).collect();
        assert_eq!(field_names(&schema, "MutableGraph").await, listed(updates));

        for (name, call, path) in MUTATIONS {
            let operation = if call.contains("$file") {
                "mutation($file: Upload!)"
            } else {
                "mutation"
            };
            let response = run_with_upload(&schema, &format!("{operation} {{ {call} }}")).await;
            let code = &response["errors"][0]["extensions"]["code"];
            assert_eq!(code, "WRITE_UNSUPPORTED", "{name}: {response}");
            assert_eq!(
                take_calls(),
                vec![(path.to_string(), GraphWrite::Other)],
                "{name}"
            );
        }
        for (name, call) in UPDATES {
            let query = format!(r#"{{ updateGraph(path: "g") {{ {call} }} }}"#);
            let response = run_with_upload(&schema, &query).await;
            let code = &response["errors"][0]["extensions"]["code"];
            assert_eq!(code, "WRITE_ELSEWHERE", "{name}: {response}");
            assert_eq!(
                take_calls(),
                vec![("g".to_owned(), GraphWrite::Update)],
                "{name}"
            );
        }
        let response =
            run_with_upload(&schema, r#"{ graph(path: "g") { exportTo(path: "dst") } }"#).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
            "{response}"
        );
        assert_eq!(take_calls(), vec![("dst".to_owned(), GraphWrite::Other)]);
        assert_eq!(hash_files(tmp.path()), before);
        assert_eq!(
            data.get_graph_for_test("g")
                .await
                .unwrap()
                .graph()
                .count_nodes(),
            1
        );

        // Updates pass while every other write is refused: the nested flush is asked too.
        *rule.lock() = |_, write| match write {
            GraphWrite::Update => Ok(()),
            GraphWrite::Other => Err(WriteRefused::Unsupported),
        };
        let added = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "b") { success } } }"#;
        let response = run_with_upload(&schema, added).await;
        assert_eq!(
            response["data"]["updateGraph"]["addNode"]["success"], true,
            "{response}"
        );
        assert_eq!(take_calls(), vec![("g".to_owned(), GraphWrite::Update)]);
        let response = run_with_upload(&schema, r#"{ updateGraph(path: "g") { flush } }"#).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
            "{response}"
        );
        let asked = take_calls();
        assert_eq!(
            asked,
            [("g", GraphWrite::Update), ("g", GraphWrite::Other)].map(|(p, w)| (p.to_owned(), w))
        );

        // A namespace delete asks about every graph in it before anything is removed.
        *rule.lock() = |path, _| match path {
            "ns/h" => Err(WriteRefused::Unsupported),
            _ => Ok(()),
        };
        let response =
            run_with_upload(&schema, r#"mutation { deleteNamespace(path: "ns") }"#).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"], "WRITE_UNSUPPORTED",
            "{response}"
        );
        assert_eq!(
            take_calls().last(),
            Some(&("ns/h".to_owned(), GraphWrite::Other))
        );
        assert!(tmp.path().join("ns/h").exists());
        assert!(data.get_graph_for_test("ns/h").await.is_ok());
    }

    #[tokio::test]
    async fn check_write_runs_the_write_gate() {
        let tmp = tempfile::tempdir().unwrap();
        let data = Data::new(
            tmp.path(),
            &AppConfigBuilder::new().build(),
            Default::default(),
        );
        assert!(data.check_write("g", GraphWrite::Update).is_ok());
        data.work_dir()
            .set_write_gate(|_, _| Err(WriteRefused::Elsewhere));
        assert!(matches!(
            data.check_write("g", GraphWrite::Update),
            Err(GQLError::WriteElsewhere { graph }) if graph == "g"
        ));
    }
}
