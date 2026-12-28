// Path validation errors are large (~136 bytes) but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    auth_policy::{
        AuthorizationPolicy, DynGraphWithFolder, GraphPermission, GraphPin,
        MaybeCachedFilteredRead, MutationNotifier, PermissionLevel,
    },
    cache::GraphCache,
    config::{app_config::AppConfig, cache_config::CacheConfig},
    graph::{GraphWithVectors, GraphWithVectorsInner, PluginData},
    model::graph::{
        filter_expr_input::GqlFilter,
        filtering::{GraphAccessFilter, HiddenKeys},
        namespace::Namespace,
        namespaced_item::NamespacedItem,
        GqlGraphType,
    },
    paths::{
        create_dir_all_marked, get_relative_path, mark_dirty, validate_path_for_namespace_create,
        ExistingGraphFolder, InternalPathValidationError, PathValidationError, UnlockedGraphFolder,
        ValidGraphPaths, ValidPath, ValidWriteableGraphFolder, REPLACED,
    },
    rayon::{blocking_compute, blocking_flush, blocking_io},
    GQLError,
};
use async_graphql::Context;
use itertools::Either;
use raphtory::{
    db::{
        api::{
            storage::storage::{Args, Extension, PersistenceStrategy},
            view::{
                internal::CoreGraphOps, DynamicGraph, Filter, GraphViewOps, IntoDynamic,
                MaterializedGraph, StaticGraphViewOps,
            },
        },
        graph::views::property_redacted_graph::PropertyRedaction,
    },
    errors::GraphError,
    prelude::AdditionOps,
};
use raphtory_api::core::storage::graph_folder::GraphPaths;
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    fs, io,
    io::{Read, Seek},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tracing::{error, warn};
use walkdir::WalkDir;

use crate::permissions::{refine, require_at_least_read, require_graph_write, PermissionError};
#[cfg(feature = "vectors")]
use {
    crate::{error_chain, model::graph::vectorised_graph::GqlVectorisedGraph},
    raphtory_vectors::{
        cache::CachedEmbeddingModel, storage::LazyDiskVectorCache, template::DocumentTemplate,
        vectorisable::Vectorisable, vectorised_graph::VectorisedGraph,
    },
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
    /// Open storage read-only. New versions replace the cache entry while readers retain the old one.
    Snapshots,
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
            Self::All | Self::Snapshots => true,
            Self::Only(graphs) => graphs.contains(path),
        }
    }
}

/// The server working directory.
#[derive(Debug)]
pub struct WorkDir {
    /// Path to the working directory.
    path: PathBuf,
    /// Lock for filesystem operations.
    lock: Arc<RwLock<()>>,
}

impl WorkDir {
    fn new(path: impl Into<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            path: path.into(),
            lock: Arc::new(RwLock::new(())),
        })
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
    dir: Arc<WorkDir>,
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
}

/// Graphs whose queries wait before loading them from disk, as something is replacing them.
#[derive(Default)]
pub(crate) struct HeldReloads {
    held: parking_lot::Mutex<Holds>,
    freed: Notify,
}

/// The holds in place, each numbered in the order it was taken.
#[derive(Default)]
struct Holds {
    taken: u64,
    by_path: HashMap<String, Vec<u64>>,
}

impl HeldReloads {
    fn hold(&self, path: &str) -> ReloadHold<'_> {
        let mut held = self.held.lock();
        let number = held.taken;
        held.taken += 1;
        held.by_path
            .entry(path.to_owned())
            .or_default()
            .push(number);
        ReloadHold {
            reloads: self,
            path: path.to_owned(),
            number,
        }
    }

    /// Returns once the holds that were on the graph at `path` at the first poll are gone.
    async fn wait(&self, path: &str) {
        let arrived = self.held.lock().taken;
        let mut freed = std::pin::pin!(self.freed.notified());
        loop {
            // Listening before the check, so a hold dropped between the two is not missed.
            freed.as_mut().enable();
            let oldest = self.held.lock().by_path.get(path).map(|holds| holds[0]);
            if oldest.is_none_or(|oldest| oldest >= arrived) {
                return;
            }
            freed.as_mut().await;
            freed.set(self.freed.notified());
        }
    }
}

/// Keeps queries from loading a graph from disk until dropped.
pub(crate) struct ReloadHold<'a> {
    reloads: &'a HeldReloads,
    path: String,
    number: u64,
}

impl Drop for ReloadHold<'_> {
    fn drop(&mut self) {
        let mut held = self.reloads.held.lock();
        if let Some(holds) = held.by_path.get_mut(&self.path) {
            holds.retain(|number| *number != self.number);
            if holds.is_empty() {
                held.by_path.remove(&self.path);
            }
        }
        drop(held);
        self.reloads.freed.notify_waiters();
    }
}

tokio::task_local! {
    /// The path and graph of a read whose policy is refining it.
    static REFINING: (String, GraphWithVectors);
}

/// Inner struct with a drop implementation that cleans up the graphs.
pub struct DataInner {
    /// The server working directory. Operations that modify the underlying server
    /// filesystem should always acquire the guards from this struct.
    ///
    /// Note that lock acquisition order should always be `work_dir` -> `cache` guards
    /// to prevent deadlocks.
    ///
    /// A graph's readers are waited for before the write guard is taken, never under it. A
    /// request that holds one graph can need this lock to finish, and would then wait for the
    /// guard while the guard's holder waits for the request. Such requests are:
    /// - a query over two graphs, and `exportTo`: loading the second graph takes the read guard;
    /// - `copyGraph` and `createSubgraph`: inserting the new graph takes the write guard.
    pub(crate) work_dir: Arc<WorkDir>,
    /// Cache holding graphs loaded from disk.
    pub(crate) cache: GraphCache,
    /// Graphs being replaced or deleted that queries may not load again yet.
    pub(crate) held_reloads: HeldReloads,
    #[cfg(feature = "vectors")]
    pub(crate) vector_cache: LazyDiskVectorCache,
    pub(crate) graph_args: Args,
    pub(crate) read_only: ReadOnlyGraphs,
    pub(crate) allowed_parquet_paths: Vec<PathBuf>,
}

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
                held_reloads: HeldReloads::default(),
                #[cfg(feature = "vectors")]
                vector_cache: LazyDiskVectorCache::new(work_dir.join(".vector-cache")),
                graph_args,
                read_only: if configs
                    .extensions
                    .iter()
                    .any(|ext| ext.uses_graph_snapshots())
                {
                    ReadOnlyGraphs::Snapshots
                } else {
                    ReadOnlyGraphs::from_config(cache_configs)
                },
                allowed_parquet_paths: configs.parquet.allowed_paths.clone(),
            }),
            auth_policy: None,
        }
    }

    pub fn graph_args(&self) -> Args {
        self.inner.graph_args.clone()
    }

    pub fn work_dir(&self) -> &Arc<WorkDir> {
        &self.inner.work_dir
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
    /// `get_graph_with_write_permission` instead.
    async fn get_graph_unchecked(&self, path: &str) -> Result<GraphWithVectors, GQLError> {
        // A policy refining a read of this graph gets the graph that read holds, not a reload.
        let refining = REFINING.try_with(|(held, graph)| (held == path).then(|| graph.clone()));
        if let Ok(Some(graph)) = refining {
            return Ok(graph);
        }

        // Fast path without the work_dir guard if the graph is in the cache.
        if let Some(graph) = self.inner.cache.get(path) {
            return Ok(graph);
        }

        // Waited for before the work_dir guard, which whatever replaces the graph needs.
        self.inner.held_reloads.wait(path).await;

        // Acquire the work_dir guard to read the graph from disk.
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;

        Ok(self
            .inner
            .cache
            .get_or_insert(path, self.read_graph_from_disk(folder))
            .await?)
    }

    /// The plugin data of the served graph at `path`.
    pub async fn plugin_data(&self, path: &str) -> Result<PluginData, GQLError> {
        Ok(self.get_graph_unchecked(path).await?.plugin_data().clone())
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
        filter: &GqlFilter,
    ) -> Result<(), AccessFilterError> {
        let graph = self
            .get_graph_unchecked(path)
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
    /// rather than under the lock leaves other graphs loadable meanwhile.
    ///
    /// The caller must not hold the graph at `path` or a view of it, or this waits forever.
    pub(crate) async fn write_work_dir_replacing(&self, path: &str) -> WorkDirWriteGuard {
        let mut hold = None;
        loop {
            self.release_graph(path).await;
            let work_dir = self.inner.work_dir.write().await;
            // A query can reload the graph before the lock is taken. Waiting for it under the
            // lock would deadlock if that query then needs the lock, so wait outside it again.
            if !self.is_cached(path) {
                return work_dir;
            }
            // Later queries now wait instead of reloading it, so this cannot go round forever.
            hold.get_or_insert_with(|| self.hold_reloads(path));
        }
    }

    /// Makes queries that find the graph at `path` out of the cache wait, until the hold drops.
    pub(crate) fn hold_reloads(&self, path: &str) -> ReloadHold<'_> {
        self.inner.held_reloads.hold(path)
    }

    /// Takes the graph at `path` out of the cache and flushes it, which waits for queries still
    /// using it. Call it before taking the work dir write guard, see
    /// [`Self::write_work_dir_replacing`].
    pub(crate) async fn release_graph(&self, path: &str) {
        self.inner
            .cache
            .invalidate_with(path, |old_graph| self.flush_graph(old_graph))
            .await;
    }

    pub(crate) fn is_cached(&self, path: &str) -> bool {
        self.inner.cache.contains_key(path)
    }

    /// Inserts a copy of `view` at `path`, replacing the graph there if `overwrite`.
    ///
    /// The copy shares nothing with `view`, and `view` is dropped before the replaced graph's
    /// readers are waited for, as it can be one of them. With disk storage the copy is written
    /// once, to a scratch folder in the work dir, and moved into place, so it is never held in
    /// memory.
    pub(crate) async fn insert_copy(
        &self,
        view: impl StaticGraphViewOps,
        path: &str,
        overwrite: bool,
    ) -> Result<(), GQLError> {
        let copy = if Extension::disk_storage_enabled() {
            let scratch = tempfile::Builder::new()
                .prefix(".copy-")
                .tempdir_in(self.inner.work_dir.path())?;
            let scratch_dir = scratch.path().to_path_buf();
            let args = self.inner.graph_args.clone();
            blocking_compute(move || view.materialize_at_with_config(&scratch_dir, args)?.flush())
                .await??;
            Either::Right(scratch)
        } else {
            Either::Left(blocking_compute(move || view.materialize()).await??)
        };
        let work_dir = if overwrite {
            self.write_work_dir_replacing(path).await
        } else {
            self.inner.work_dir.write().await
        };
        let folder = work_dir.validate_path_for_insert(path, overwrite)?;
        match copy {
            Either::Left(graph) => self.insert_graph(folder, graph).await?,
            Either::Right(scratch) => {
                self.insert_graph_written_by(folder, move |folder| folder.move_graph_from(&scratch))
                    .await?
            }
        }
        Ok(())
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
        let read_only = self.inner.read_only.is_read_only(&key);

        self.inner
            .cache
            .insert_or_replace_with(&key, |old_graph| async {
                self.flush_graph(old_graph).await;

                blocking_compute(move || {
                    let (is_dirty, new_graph) = writeable_folder.write_graph_data(graph, args)?;
                    let folder = writeable_folder.finish()?;
                    let graph = GraphWithVectors::new(new_graph, None, folder.as_existing()?);
                    graph.set_dirty(is_dirty);
                    Ok::<_, InsertionError>(if read_only {
                        graph.into_read_only()
                    } else {
                        graph
                    })
                })
                .await?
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
        let args = self.inner.graph_args.clone();
        self.insert_graph_written_by(folder, move |folder| folder.write_graph_bytes(bytes, args))
            .await
    }

    /// Inserts the graph that `write` puts into `folder`, loaded back from there.
    async fn insert_graph_written_by(
        &self,
        folder: ValidWriteableGraphFolder,
        write: impl FnOnce(&ValidWriteableGraphFolder) -> Result<(), PathValidationError>
            + Send
            + 'static,
    ) -> Result<(), InsertionError> {
        let key = folder.local_path().to_owned();
        let path = key.clone();

        self.inner
            .cache
            .insert_or_replace_with(&key, |old_graph| async move {
                self.flush_graph(old_graph).await;

                let existing = blocking_io(move || {
                    write(&folder)?;
                    folder.finish()?.as_existing()
                })
                .await?;

                self.read_graph_from_disk(existing)
                    .await
                    .map_err(|e| InsertionError::from_graph_err(&path, e))
            })
            .await?;
        self.notify_graph_mutated(&key);
        Ok(())
    }

    pub async fn delete_graph(&self, path: &str) -> Result<(), DeletionError> {
        let work_dir = self.write_work_dir_replacing(path).await;
        let graph_folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let key = graph_folder.local_path().to_string();
        let dirty_file = mark_dirty(graph_folder.root()).map_err(|err| {
            DeletionError::from_inner(path, MutationErrorInner::InvalidInternal(err))
        })?;

        self.inner
            .cache
            .invalidate_with(&key, |old_graph| async {
                self.flush_graph(old_graph).await;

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

    /// One rename under the work dir write lock; `granted` runs under it and its failure renames back.
    pub(crate) async fn move_graph(
        &self,
        path: &str,
        new_path: &str,
        overwrite: bool,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let io_err = |e: io::Error| InsertionError::from_inner(new_path, e.into());
        let mut release_dst = overwrite;
        // Readers are waited for outside the lock, so the lock is retaken until none came back.
        let mut came_back = None;
        let (work_dir, src, dst, replace) = loop {
            // The graph that came back is taken out last, with queries kept from loading it again.
            let (first, last) = match came_back {
                Some(held) if held == new_path => (path, new_path),
                _ => (new_path, path),
            };
            if first == path || release_dst {
                self.take_out_saved(first).await?;
            }
            // Held for this round only: a query that has one graph may be waiting to load the other.
            let _hold = came_back.map(|held| self.hold_reloads(held));
            if last == path || release_dst {
                self.take_out_saved(last).await?;
            }
            let work_dir = self.inner.work_dir.write().await;
            let src = ExistingGraphFolder::try_from(work_dir.clone().into(), path)?
                .root()
                .to_path_buf();
            let dst = ValidPath::try_new(work_dir.to_path_buf(), new_path)?;
            let (is_graph, is_namespace) = (dst.is_graph(), dst.is_namespace());
            let dst = dst.into_path();
            let same = is_graph
                && fs::canonicalize(&dst).map_err(io_err)?
                    == fs::canonicalize(&src).map_err(io_err)?;
            if is_namespace {
                return Err(PathValidationError::NamespaceExistsError(new_path.into()).into());
            }
            if is_graph && !same && !overwrite {
                return Err(PathValidationError::GraphExistsError(new_path.into()).into());
            }
            if !self.is_cached(path) && !self.is_cached(new_path) {
                break (work_dir, src, dst, is_graph && !same);
            }
            release_dst = true;
            came_back = Some(if self.is_cached(path) { path } else { new_path });
        };

        let internal_err =
            |e: InternalPathValidationError| InsertionError::from_inner(new_path, e.into());
        let (held, parent) = (work_dir.clone(), dst.parent().map(Path::to_path_buf));
        let made = blocking_io(move || {
            let _held = held;
            create_dir_all_marked(&parent.ok_or(InternalPathValidationError::MissingParent)?)
        });
        made.await.map_err(internal_err)?;
        // No await from here on: a dropped request cannot stop part way.
        let replaced = replace
            .then(|| set_aside(&dst))
            .transpose()
            .map_err(internal_err)?;
        let moved = match fs::rename(&src, &dst) {
            Err(err) => Err(io_err(err).into()),
            Ok(()) => granted().or_else(|refused| {
                fs::rename(&dst, &src).map_err(|err| {
                    error!(
                        "Graph {path} stayed at {new_path} without its grant ({refused}): {err}"
                    );
                    io_err(err)
                })?;
                Err(refused)
            }),
        };
        if let Some(replaced) = replaced {
            match &moved {
                Ok(()) => replaced.remove(work_dir.clone()),
                Err(_) if !dst.exists() => replaced.put_back(&dst),
                Err(_) => replaced.keep(new_path),
            }
        }
        moved?;
        drop(work_dir);
        self.notify_graph_mutated(path);
        self.notify_graph_mutated(new_path);
        Ok(())
    }

    /// Waits for the graph's users, then saves it; spawned, so a dropped request still saves it.
    async fn take_out_saved(&self, path: &str) -> Result<(), InsertionError> {
        let (data, key) = (self.clone(), path.to_owned());
        let taken = tokio::spawn(async move {
            let (data, key) = (&data, &key);
            let taken = data.inner.cache.remove_with(key, |graph| async move {
                let inner = graph.into_inner().await;
                data.wait_for_readers(key, &inner).await;
                let graph = GraphWithVectors::from_inner(inner);
                save_graph(graph.clone()).await.map_err(|err| {
                    graph.set_dirty(true);
                    (err, graph)
                })
            });
            taken.await
        });
        let taken = taken.await.map_err(io::Error::other);
        let err = |err: MutationErrorInner| InsertionError::from_inner(path, err);
        taken.map_err(|e| err(e.into()))?.map_err(err)
    }

    pub async fn delete_namespace(
        &self,
        namespace: Namespace,
        descendants: &Vec<NamespacedItem>,
    ) -> Result<(), DeletionError> {
        let path = namespace.local_path();
        if path.is_empty() {
            return Err(DeletionError::PathValidation(
                PathValidationError::EmptyPath,
            ));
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
                        self.flush_graph(old_graph).await;
                    })
                    .await;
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
        blocking_io(move || create_dir_all_marked(&target))
            .await
            .map_err(|err| InsertionError::from_inner(path, err.into()))
    }

    /// Check a private snapshot before it is installed, without putting the
    /// graph into the live cache or modifying its vector collections.
    #[cfg(feature = "vectors")]
    pub async fn verify_snapshot_vectors(
        &self,
        path: &Path,
        graph: MaterializedGraph,
    ) -> Result<(), GQLError> {
        VectorisedGraph::read_snapshot(path, graph, &self.inner.vector_cache).await?;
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
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let fallback = graph;

        self.inner
            .cache
            .insert_or_replace_with(path, |old_graph| async move {
                let current = old_graph.unwrap_or(fallback);
                if let Some(old) = current.vectors() {
                    old.retire(&vectors);
                }
                let updated = GraphWithVectors::new(current.graph().clone(), Some(vectors), folder);
                updated.set_dirty(current.is_dirty());
                Ok::<_, GQLError>(updated)
            })
            .await?;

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

    /// Update the folder under the cache entry lock. Readers of an immutable
    /// snapshot can finish on the old handle without a flush or a wait.
    pub async fn replace_snapshot(
        &self,
        path: &str,
        update: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        if !matches!(self.inner.read_only, ReadOnlyGraphs::Snapshots) {
            return Err(GQLError::Plugin("Snapshot storage required".into()));
        }
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        self.inner
            .cache
            .invalidate_with(path, |_old| async move {
                let root = folder.root().to_path_buf();
                blocking_io(move || update(&root)).await?;
                self.notify_graph_mutated(path);
                Ok(())
            })
            .await
    }

    /// Swaps the served graph: `prepare`, flush the old one, `commit` on its folder, serve the new.
    pub async fn replace_graph(
        &self,
        ctx: &Context<'_>,
        path: &str,
        prepare: impl std::future::Future<Output = Result<Option<MaterializedGraph>, GQLError>>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        let read_only = self.inner.read_only.is_read_only(path);

        self.inner
            .cache
            .insert_or_replace_with(path, |old_graph| async move {
                let new_graph = prepare.await?;

                // the folder changes only once the old graph is unreferenced and flushed
                self.flush_graph(old_graph).await;

                let root = folder.root().to_path_buf();
                blocking_io(move || commit(&root))
                    .await
                    .map_err(|e| InsertionError::from_graph_err(path, e))?;
                self.notify_graph_mutated(path);

                match new_graph {
                    Some(graph) => {
                        let graph = GraphWithVectors::new(graph, None, folder);
                        Ok::<_, GQLError>(if read_only {
                            graph.into_read_only()
                        } else {
                            graph
                        })
                    }
                    None => Ok(self
                        .read_graph_from_disk(folder)
                        .await
                        .map_err(|e| InsertionError::from_graph_err(path, e))?),
                }
            })
            .await
    }

    async fn read_graph_from_disk(
        &self,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        let args = self.inner.graph_args.clone();
        #[cfg(feature = "vectors")]
        let cache = self.inner.vector_cache.clone();
        GraphWithVectors::read_from_folder(
            &folder,
            #[cfg(feature = "vectors")]
            &cache,
            args,
            &self.inner.read_only,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// Data permission methods
// ---------------------------------------------------------------------------

impl Data {
    /// Loads and filters the graph, pinned in the cache until the [`GraphPin`] drops.
    ///
    /// ⚠ Skips permission checks: `filter` must come from an already-verified permission.
    pub async fn load_filtered_pinned(
        &self,
        path: &str,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<(DynGraphWithFolder, GraphPin), GQLError> {
        let gwv = self.get_graph_unchecked(path).await?;
        Self::filter_loaded(gwv, graph_type, filter).await
    }

    /// [`Self::load_filtered_pinned`] for a graph already loaded.
    async fn filter_loaded(
        gwv: GraphWithVectors,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<(DynGraphWithFolder, GraphPin), GQLError> {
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

    /// The read a refinement of `gwv` resolved to, applying its filter if it has one, with the
    /// plugin data of `gwv`.
    async fn load_refined(
        gwv: GraphWithVectors,
        refined: MaybeCachedFilteredRead,
        graph_type: Option<GqlGraphType>,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph, PluginData), GQLError> {
        let plugin_data = gwv.plugin_data().clone();
        let view = match refined {
            MaybeCachedFilteredRead::FromCache(prepared) => prepared,
            MaybeCachedFilteredRead::Filter(filter) => {
                Self::filter_loaded(gwv, graph_type, filter.as_ref())
                    .await?
                    .0
            }
        };
        let (folder, graph) = view.into_parts();
        Ok((folder, graph, plugin_data))
    }

    /// Refines a read of `loaded`, the graph at `path`, which the policy gets if it loads it again.
    async fn refine_loaded(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
        perm: GraphPermission,
        loaded: &Result<GraphWithVectors, GQLError>,
    ) -> Result<MaybeCachedFilteredRead, GQLError> {
        let refining = refine(ctx, &self.auth_policy, path, graph_type, perm);
        match loaded {
            Ok(graph) => {
                REFINING
                    .scope((path.to_owned(), graph.clone()), refining)
                    .await
            }
            Err(_) => refining.await,
        }
    }

    /// For the `graph()` resolver: permission denial → `Ok(None)` (null to client, hides
    /// existence and access level). Load failure → `Err` (graph was deleted, etc.).
    /// Comes with the plugin data of the served graph the view is of.
    pub async fn get_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
    ) -> Result<Option<(UnlockedGraphFolder, DynamicGraph, PluginData)>, GQLError> {
        match require_at_least_read(ctx, &self.auth_policy, path) {
            Ok(perm) => {
                // Loaded before refining, so the plugin data is of the graph the view is over.
                // A load error waits for the refinement, so a caller it denies cannot tell a
                // missing graph from a hidden one.
                let loaded = self.get_graph_unchecked(path).await;
                let refined = self
                    .refine_loaded(ctx, path, graph_type, perm, &loaded)
                    .await;
                match refined {
                    Ok(refined) => Self::load_refined(loaded?, refined, graph_type)
                        .await
                        .map(Some),
                    // Refinement denied access — hide the graph, as with any other read denial.
                    Err(GQLError::Permission(_)) => Ok(None),
                    // The read was allowed but could not be prepared, as `load_refined` reports it.
                    Err(e) => Err(e),
                }
            }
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
        let loaded = self.get_graph_unchecked(path).await;
        let refined = self
            .refine_loaded(ctx, path, graph_type, perm, &loaded)
            .await?;
        let (folder, graph, _) = Self::load_refined(loaded?, refined, graph_type).await?;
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
        let graph = self.get_graph_unchecked(path).await?;
        Ok(graph)
    }

    /// Checks write permission then returns the raw `GraphWithVectors` for mutation operations.
    pub async fn get_graph_with_write_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
    ) -> Result<GraphWithVectors, GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        let graph = self.get_graph_unchecked(path).await?;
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
        let graph = self.get_graph_unchecked(path).await?;
        Ok(graph.vectors().cloned().map(|g| g.into()))
    }
}

/// How often [`Data::wait_for_readers`] looks again, backing off from the first to the second.
const READER_POLL_MIN: Duration = Duration::from_millis(5);
const READER_POLL_MAX: Duration = Duration::from_millis(200);
/// It logs a warning each time it has waited this long.
const READER_WAIT_WARN: Duration = Duration::from_secs(10);

impl Data {
    /// Flushes the graph to avoid errors due to writing to deleted directory.
    ///
    /// Note that this method waits until nothing else holds `graph` or a view of it.
    /// Do NOT call while the same task still holds one.
    async fn flush_graph(&self, graph: Option<GraphWithVectors>) {
        if let Some(old_graph) = graph {
            let path = old_graph.folder().local_path().to_owned();
            let inner = old_graph.into_inner().await;
            self.wait_for_readers(&path, &inner).await;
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

    /// Waits until no view of `graph`, the graph taken out of the cache at `path`, is left.
    /// Nothing signals when a view is dropped, so this polls.
    async fn wait_for_readers(&self, path: &str, graph: &GraphWithVectorsInner) {
        let mut wait = READER_POLL_MIN;
        let mut waited = Duration::ZERO;
        loop {
            // Each time round: a view the policy was still caching when this started lands in
            // its cache later.
            self.inner.cache.release_policy_views(path);
            if !graph.has_readers() {
                return;
            }
            tokio::time::sleep(wait).await;
            waited += wait;
            if waited >= READER_WAIT_WARN {
                warn!("Still waiting for the readers of graph {path} before replacing it");
                waited = Duration::ZERO;
            }
            wait = (wait * 2).min(READER_POLL_MAX);
        }
    }
}

/// Saves `graph` to its folder, writes held only in memory included, so a rename takes them along.
async fn save_graph(graph: GraphWithVectors) -> Result<(), MutationErrorInner> {
    let saved = blocking_flush(move || match graph.is_dirty() {
        true => graph.persist(),
        false if graph.graph().core_graph().is_immutable() => Ok(()),
        false => graph.graph().flush(),
    });
    Ok(saved.await.map_err(io::Error::other)??)
}

/// A graph a move renamed to a hidden sibling, under a crash marker that names it.
struct Replaced {
    aside: PathBuf,
    marker: PathBuf,
}

/// Renames the graph at `dst` aside, so a move that fails can put it back.
fn set_aside(dst: &Path) -> Result<Replaced, InternalPathValidationError> {
    let aside = dst.with_file_name(REPLACED);
    let marker = mark_dirty(&aside)?;
    if let Err(err) = fs::rename(dst, &aside) {
        fs::remove_file(&marker)?;
        return Err(err.into());
    }
    Ok(Replaced { aside, marker })
}

impl Replaced {
    fn put_back(self, dst: &Path) {
        match fs::rename(&self.aside, dst).and_then(|()| fs::remove_file(&self.marker)) {
            Ok(()) => {}
            Err(err) => error!("Failed to put back {}: {err}", dst.display()),
        }
    }

    /// Leaves the graph on disk under a name of its own, out of reach of the crash cleanup.
    fn keep(self, new_path: &str) {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis());
        let kept = self.aside.with_file_name(format!("{REPLACED}-{millis}"));
        let at = match fs::rename(&self.aside, &kept) {
            Ok(()) => kept,
            Err(_) => self.aside,
        };
        if let Err(err) = fs::remove_file(&self.marker) {
            error!("Failed to remove {}: {err}", self.marker.display());
        }
        error!(
            "Graph {new_path} was replaced by a failed move and is kept at {}",
            at.display()
        );
    }

    /// Runs on after the request, holding `work_dir` until the graph is gone.
    fn remove(self, work_dir: WorkDirWriteGuard) {
        tokio::task::spawn_blocking(move || {
            let _held = work_dir;
            let removed =
                fs::remove_dir_all(&self.aside).and_then(|()| fs::remove_file(&self.marker));
            if let Err(err) = removed {
                warn!(
                    "Failed to remove {}, left to clean up: {err}",
                    self.aside.display()
                );
            }
        });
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
mod move_tests;

#[cfg(test)]
pub(crate) mod data_tests {
    use super::InsertionError;
    use crate::{
        config::app_config::AppConfigBuilder,
        data::Data,
        paths::{mark_dirty, ExistingGraphFolder, ValidGraphPaths, DIRTY_DIRECTORY},
        server::GraphServer,
    };
    use itertools::Itertools;
    use raphtory::{
        db::api::{
            storage::storage::Args,
            view::{
                internal::{CoreGraphOps, InternalStorageOps},
                MaterializedGraph,
            },
        },
        prelude::*,
    };
    use raphtory_api::core::storage::graph_folder::GraphPaths;
    #[cfg(feature = "vectors")]
    use raphtory_vectors::{
        custom::serve_custom_embedding, storage::OpenAIEmbeddings, template::DocumentTemplate,
    };
    use std::{
        collections::HashMap,
        fs,
        path::Path,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };
    use tokio::time::sleep;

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
    async fn a_waiting_load_is_not_held_by_a_hold_taken_after_it_arrived() {
        let reloads = super::HeldReloads::default();
        let first = reloads.hold("g");
        let mut waiting = std::pin::pin!(reloads.wait("g"));
        let poll = Duration::from_millis(50);
        assert!(tokio::time::timeout(poll, waiting.as_mut()).await.is_err());

        let second = reloads.hold("g");
        drop(first);
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("the load goes ahead once the holds it found are gone");
        // a load arriving now does wait for the second hold
        let mut later = std::pin::pin!(reloads.wait("g"));
        assert!(tokio::time::timeout(poll, later.as_mut()).await.is_err());
        drop(second);
        tokio::time::timeout(Duration::from_secs(2), later)
            .await
            .expect("the later load goes ahead once the second hold is gone");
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
            .openai(
                OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
                None,
            )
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

    #[cfg(feature = "vectors")]
    #[tokio::test]
    async fn test_revectorise_removes_previous_generations() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        let tmp_work_dir = tempfile::tempdir().unwrap();
        let port = 1748;
        let name = "revectorised_vg";

        let graph = Graph::new();
        for node in ["alice", "bob"] {
            graph
                .add_node(0, node, [("doc", node.to_string())], None, None)
                .unwrap();
        }
        graph.encode(tmp_work_dir.path().join(name)).unwrap();

        let configs = AppConfigBuilder::new().build();
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
        let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(
                OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
                None,
            )
            .await
            .unwrap();
        let template = DocumentTemplate {
            node_template: Some("{{ properties.doc }}".to_owned()),
            edge_template: None,
        };

        for _ in 0..3 {
            data.vectorise_folder(name, &template, model.clone())
                .await
                .unwrap();
        }

        let graph = data.get_graph_unchecked(name).await.unwrap();
        let db = graph
            .folder()
            .graph_folder()
            .vectors_path()
            .unwrap()
            .join("db");
        let mut tables: Vec<_> = fs::read_dir(db)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        tables.sort();
        assert_eq!(tables, ["edges_2.lance", "nodes_2.lance"]);
        assert_eq!(search_hits(&data, name, "alice").await, 2);
    }

    #[cfg(feature = "vectors")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_searches_survive_concurrent_revectorise_and_reload() {
        fn fake_embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }

        let tmp_work_dir = tempfile::tempdir().unwrap();
        let port = 1747;
        let name = "raced_vg";
        let other = "evictor";

        let graph = Graph::new();
        for node in ["alice", "bob"] {
            graph
                .add_node(0, node, [("doc", node.to_string())], None, None)
                .unwrap();
        }
        graph.encode(tmp_work_dir.path().join(name)).unwrap();
        create_graph_folder(&tmp_work_dir.path().join(other));

        // capacity 1: reading `other` evicts the vectorised graph, so its next read reloads it
        let configs = AppConfigBuilder::new().with_cache_capacity(1).build();
        let data = Data::new(tmp_work_dir.path(), &configs, Default::default());
        let _embedding_server = serve_custom_embedding(None, port, fake_embedding).await;
        let model = data
            .inner
            .vector_cache
            .resolve()
            .await
            .unwrap()
            .openai(
                OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
                None,
            )
            .await
            .unwrap();
        let template = DocumentTemplate {
            node_template: Some("{{ properties.doc }}".to_owned()),
            edge_template: None,
        };
        data.vectorise_folder(name, &template, model.clone())
            .await
            .unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|reader| {
                let (data, done) = (data.clone(), done.clone());
                tokio::spawn(async move {
                    let mut searches = 0;
                    while !done.load(Ordering::Relaxed) {
                        assert_eq!(search_hits(&data, name, "alice").await, 2);
                        if reader == 0 {
                            data.get_graph_unchecked(other).await.unwrap();
                        }
                        searches += 1;
                    }
                    searches
                })
            })
            .collect();

        let rounds = 10;
        for _ in 0..rounds {
            data.vectorise_folder(name, &template, model.clone())
                .await
                .unwrap();
        }
        done.store(true, Ordering::Relaxed);
        for reader in readers {
            assert!(reader.await.unwrap() > 0);
        }

        let graph = data.get_graph_unchecked(name).await.unwrap();
        let db = graph
            .folder()
            .graph_folder()
            .vectors_path()
            .unwrap()
            .join("db");
        let mut tables: Vec<_> = fs::read_dir(db)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        tables.sort();
        assert_eq!(
            tables,
            [
                format!("edges_{rounds}.lance"),
                format!("nodes_{rounds}.lance")
            ]
        );
        assert_eq!(search_hits(&data, name, "alice").await, 2);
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
                .openai(embeddings.clone().into(), None)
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
            .openai(embeddings.into(), None)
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
            .openai(
                OpenAIEmbeddings::new("whatever", format!("http://localhost:{port}")).into(),
                None,
            )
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
}
