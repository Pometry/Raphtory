//! Graph access coordinates cache entries, filesystem operations and permissions.
//! Extension callbacks live in `data/hooks.rs`. Replacement must release handles before
//! waiting for readers, since a reader may need the work directory to finish its query.

// Path validation errors are large (~136 bytes) but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    auth_policy::{AuthorizationPolicy, MutationNotifier},
    cache::{ActiveEntry, GraphCache},
    config::{app_config::AppConfig, cache_config::CacheConfig},
    graph::GraphWithVectors,
    model::graph::{namespace::Namespace, namespaced_item::NamespacedItem},
    paths::{
        create_dir_all_marked, get_relative_path, mark_dirty, validate_path_for_namespace_create,
        ExistingGraphFolder, InternalPathValidationError, PathValidationError, ValidGraphPaths,
        ValidPath, ValidWriteableGraphFolder, REPLACED,
    },
    rayon::{blocking_compute, blocking_flush, blocking_io},
    GQLError,
};
use async_graphql::Context;
use itertools::Either;
use raphtory::{
    db::api::{
        storage::storage::{Args, Extension, PersistenceStrategy},
        view::{internal::InternalStorageOps, GraphViewOps, MaterializedGraph, StaticGraphViewOps},
    },
    errors::GraphError,
    prelude::AdditionOps,
};
use raphtory_api::core::storage::graph_folder::{DataFolder, GraphFolder, GraphPaths};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    convert::Infallible,
    fmt::{self, Debug, Formatter},
    fs, io,
    io::{Read, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{
    Mutex, Notify, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
};
use tracing::{error, warn};
use walkdir::WalkDir;

mod hooks;
mod read;
pub use read::AccessFilterError;
mod retained_move;
pub use hooks::{graph_name, GraphWrite, ReadHold, VersionPicker, WriteRefused};

#[cfg(test)]
mod claim_tests;
#[cfg(test)]
mod copy_tests;
#[cfg(test)]
mod hold_tests;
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

use crate::permissions::require_graph_write;
#[cfg(feature = "vectors")]
use {
    crate::error_chain,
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

/// The server working directory.
pub struct WorkDir {
    /// Path to the working directory.
    path: PathBuf,
    /// Lock for filesystem operations.
    lock: Arc<RwLock<()>>,
    hooks: hooks::Hooks,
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
            hooks: hooks::Hooks::default(),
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

    fn try_read(self: &Arc<Self>) -> Option<WorkDirReadGuard> {
        Some(WorkDirReadGuard {
            _guard: Arc::new(self.lock.clone().try_read_owned().ok()?),
            dir: Arc::clone(self),
        })
    }

    pub async fn write(self: &Arc<Self>) -> WorkDirWriteGuard {
        WorkDirWriteGuard {
            _guard: Arc::new(self.lock.clone().write_owned().await),
            _claim: None,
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
    /// The claim of the graph being replaced or deleted.
    _claim: Option<Arc<GraphClaim>>,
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
            ValidWriteableGraphFolder::try_existing_or_new(self, path, false)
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
    /// Graphs served writable whatever `read_only` says.
    writable: parking_lot::RwLock<HashSet<String>>,
    pub(crate) allowed_parquet_paths: Vec<PathBuf>,
    /// One claim per graph path; delete and overwrite wait for it.
    claims: PathLocks,
    /// One replace or delete per graph path at a time waits to take the graph's claim.
    replace_turns: PathLocks,
}

/// Held by a server extension during long work on a graph's folder; see [`Data::claim_graph`].
#[derive(Debug)]
pub struct GraphClaim {
    _guard: OwnedMutexGuard<PathLock>,
}

/// Holders and waiters own each mutex. The registry never keeps an idle path alive.
#[derive(Clone, Debug, Default)]
struct PathLocks {
    paths: Arc<parking_lot::Mutex<HashMap<Arc<str>, Weak<Mutex<PathLock>>>>>,
}

#[derive(Debug)]
struct PathLock {
    path: Arc<str>,
    registry: PathLocks,
}

impl PathLocks {
    fn get(&self, path: &str) -> Arc<Mutex<PathLock>> {
        let mut paths = self.paths.lock();
        if let Some(lock) = paths.get(path).and_then(Weak::upgrade) {
            return lock;
        }
        let path: Arc<str> = path.into();
        let lock = Arc::new(Mutex::new(PathLock {
            path: path.clone(),
            registry: self.clone(),
        }));
        paths.insert(path, Arc::downgrade(&lock));
        lock
    }
}

impl Drop for PathLock {
    fn drop(&mut self) {
        // Another caller may already have installed a new lock for this path.
        let mut paths = self.registry.paths.lock();
        if paths
            .get(&self.path)
            .is_some_and(|lock| lock.strong_count() == 0)
        {
            paths.remove(&self.path);
        }
    }
}

/// A validated move keeps both graph claims and the directory lock through publication.
struct LockedMove {
    work_dir: WorkDirWriteGuard,
    claims: (GraphClaim, Option<GraphClaim>),
    src: PathBuf,
    dst: PathBuf,
    replace: bool,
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
                read_only: ReadOnlyGraphs::from_config(cache_configs),
                writable: Default::default(),
                allowed_parquet_paths: configs.parquet.allowed_paths.clone(),
                claims: Default::default(),
                replace_turns: Default::default(),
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
        let mut paths = self.inner.writable.write();
        if writable {
            // Old versions are served only while read-only.
            self.inner.cache.forget_versions(path);
            paths.insert(path.to_owned());
        } else {
            paths.remove(path);
        }
    }

    fn is_read_only(&self, path: &str) -> bool {
        !self.inner.writable.read().contains(path) && self.inner.read_only.is_read_only(path)
    }

    fn claim_lock(&self, path: &str) -> Arc<Mutex<PathLock>> {
        self.inner.claims.get(path)
    }

    /// Claims the graph at `path` for long work on its folder, or None while another claim of it
    /// is held. A replace or delete of the graph waits until the claim is dropped.
    pub fn claim_graph(&self, path: &str) -> Option<GraphClaim> {
        self.claim_lock(path)
            .try_lock_owned()
            .ok()
            .map(|guard| GraphClaim { _guard: guard })
    }

    fn claimed(path: &str) -> GQLError {
        GQLError::GraphClaimed { graph: path.into() }
    }

    /// The folder of the graph at `path`, which holds every version of its data.
    pub async fn graph_root(&self, path: &str) -> Result<PathBuf, GQLError> {
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        Ok(folder.graph_folder().root().to_owned())
    }

    /// A nested read may have used a different version from its write handle.
    pub(crate) fn served_view(&self, ctx: &Context<'_>, graph: &GraphWithVectors) {
        self.served(ctx, graph.folder().local_path(), graph.folder().version());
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

    /// The work dir write lock, for replacing or deleting the graph at `path`. The graph is first
    /// taken out of the cache and flushed, which waits for queries still using it. Waiting here
    /// rather than under the lock leaves other graphs loadable meanwhile. The write gate is asked
    /// again after each wait.
    ///
    /// The caller must not hold the graph at `path` or a view of it, or this waits forever.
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
        let claim = self.claim_lock(path);
        let turn = self.inner.replace_turns.get(path);
        // Two that wait at once would hand the claim to each other and never keep it.
        let _turn = turn.lock_owned().await;
        let (mut hold, mut went_round) = (None, false);
        loop {
            // Whoever holds the claim writes under this root, so wait here. The lock is not held
            // while waiting, so a new claim is not refused falsely.
            if claim.try_lock().is_err() {
                // The claim's holder may load the graph, so it is not kept waiting for this.
                hold = None;
            }
            drop(claim.clone().lock_owned().await);
            if went_round {
                // Later queries now wait instead of reloading it, so this cannot go round forever.
                hold.get_or_insert_with(|| self.hold_reloads(path));
            }
            // Before the graph is taken out: a refused graph may have a user that never lets go.
            ask()?;
            #[cfg(test)]
            pause::at(Gap::ReplacingUnclaimed).await;
            // A claim taken meanwhile may need the work dir before it is dropped: wait unguarded.
            if let Some(guard) = self.replacing_unless_claimed(path).await {
                // The answer cannot change while the claim is held.
                ask()?;
                return Ok(guard);
            }
            went_round = true;
        }
    }

    /// Makes queries that find the graph at `path` out of the cache wait, until the hold drops.
    pub(crate) fn hold_reloads(&self, path: &str) -> ReloadHold<'_> {
        self.inner.held_reloads.hold(path)
    }

    /// Acquire the write guard only after all versions have left the cache. Retry if
    /// another writer claims the path or a reader reopens it while we wait.
    /// Release the initial claim before waiting for readers to avoid a lock cycle.
    async fn replacing_unless_claimed(&self, path: &str) -> Option<WorkDirWriteGuard> {
        let claim = self.claim_graph(path)?;
        let mut entry = self.inner.cache.take_active(path).await;
        drop(claim);
        self.flush_graph(&mut entry).await;
        drop(entry);
        self.release_versions(path, |_| true).await;
        let claim = self.claim_graph(path)?;
        let guard = self.replacing_claimed(claim).await;
        // Waiting for that query under the lock would deadlock if it then needs the lock.
        (!self.is_cached(path)).then_some(guard)
    }

    /// The work dir write lock, holding `claim` until it is let go.
    async fn replacing_claimed(&self, claim: GraphClaim) -> WorkDirWriteGuard {
        let mut guard = self.inner.work_dir.write().await;
        // Let go with the guard: a claim asked for before then is refused, never waited for.
        guard._claim = Some(Arc::new(claim));
        guard
    }

    /// Takes the graph at `path` out of the cache and flushes it, which waits for queries still
    /// using it. Call it before taking the work dir write guard, see
    /// [`Self::write_work_dir_replacing`].
    pub(crate) async fn release_graph(&self, path: &str) {
        self.flush_graph(&mut self.inner.cache.take_active(path).await)
            .await;
        self.release_versions(path, |_| true).await;
    }

    /// As for active readers, wait outside the directory lock and recheck under it.
    async fn release_versions(&self, path: &str, remove: impl Fn(u32) -> bool) {
        let mut wait = READER_POLL_MIN;
        while !self.inner.cache.release_versions(path, &remove) {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(READER_POLL_MAX);
        }
    }

    pub(crate) fn is_cached(&self, path: &str) -> bool {
        self.inner.cache.iter().any(|((p, _), _)| p == path)
    }

    /// Inserts a copy of `view` at `path`, replacing the graph there if `overwrite`.
    ///
    /// The copy shares nothing with `view`, and `view` is dropped before the replaced graph's
    /// readers are waited for, as it can be one of them. With disk storage the copy is written
    /// once, to a scratch folder in the work dir, and moved into place, so it is never held in
    /// memory. A `whole` graph opened read-only from disk is copied file by file instead.
    pub(crate) async fn insert_copy(
        &self,
        view: impl StaticGraphViewOps,
        whole: bool,
        path: &str,
        overwrite: bool,
        grant: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        // Nothing writes the files of a graph opened read-only.
        let read_only = whole && view.core_graph().is_immutable();
        let files = view.disk_storage_path().and_then(Path::parent);
        let files = files.filter(|_| read_only).map(DataFolder::new);
        let copy = if Extension::disk_storage_enabled() {
            let scratch = tempfile::Builder::new()
                .prefix(".copy-")
                .tempdir_in(self.inner.work_dir.path())?;
            let scratch_dir = scratch.path().to_path_buf();
            let args = self.inner.graph_args.clone();
            let recover = files.is_none();
            blocking_compute(move || match files {
                Some(files) => Ok(scratch_dir.data_path()?.copy_from(&files)?),
                None => view.materialize_at_with_config(&scratch_dir, args)?.flush(),
            })
            .await??;
            Either::Right((scratch, recover))
        } else {
            Either::Left(blocking_compute(move || view.materialize()).await??)
        };
        let work_dir = if overwrite {
            self.write_work_dir_replacing(path).await?
        } else {
            self.inner.work_dir.write().await
        };
        let folder = work_dir.validate_path_for_insert(path, overwrite)?;
        match copy {
            Either::Left(graph) => self.insert_graph_granted(folder, graph, grant).await?,
            Either::Right((scratch, recover)) => {
                self.insert_graph_written_by(folder, recover, grant, move |folder| {
                    folder.move_graph_from(&scratch)
                })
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
        self.insert_graph_granted(writeable_folder, graph, || Ok(()))
            .await
    }

    pub(crate) async fn insert_graph_granted<E: From<InsertionError>>(
        &self,
        folder: ValidWriteableGraphFolder,
        graph: MaterializedGraph,
        grant: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let data = self.clone();
        self.insert_prepared(folder, grant, move |folder| async move {
            let key = folder.local_path().to_owned();
            let args = data.inner.graph_args.clone();
            let (graph, existing) = blocking_compute(move || {
                let (is_dirty, new_graph) = folder.write_graph_data(graph, args)?;
                let existing = folder.finish()?.as_existing()?;
                let graph = GraphWithVectors::new(new_graph, None, existing.clone());
                graph.set_dirty(is_dirty);
                Ok::<_, InsertionError>((graph, existing))
            })
            .await??;
            data.serve_written(graph, existing)
                .await
                .map_err(|e| InsertionError::from_graph_err(&key, e))
        })
        .await
    }

    /// Insert a graph serialized from a graph folder.
    pub async fn insert_graph_as_bytes<R: Read + Seek + Send + 'static>(
        &self,
        folder: ValidWriteableGraphFolder,
        bytes: R,
    ) -> Result<(), InsertionError> {
        self.insert_bytes_granted(folder, bytes, || Ok(())).await
    }

    pub(crate) async fn insert_bytes_granted<E: From<InsertionError>>(
        &self,
        folder: ValidWriteableGraphFolder,
        bytes: impl Read + Seek + Send + 'static,
        grant: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let args = self.inner.graph_args.clone();
        self.insert_graph_written_by(folder, true, grant, move |folder| {
            folder.write_graph_bytes(bytes, args)
        })
        .await
    }

    /// Inserts the graph that `write` puts into `folder`, loaded back from there.
    async fn insert_graph_written_by<E: From<InsertionError>>(
        &self,
        folder: ValidWriteableGraphFolder,
        recover: bool,
        grant: impl FnOnce() -> Result<(), E>,
        write: impl FnOnce(&ValidWriteableGraphFolder) -> Result<(), PathValidationError>
            + Send
            + 'static,
    ) -> Result<(), E> {
        let data = self.clone();
        self.insert_prepared(folder, grant, move |folder| async move {
            let path = folder.local_path().to_owned();
            let existing = blocking_io(move || {
                write(&folder)?;
                folder.finish()?.as_existing()
            })
            .await?;

            async {
                if !recover {
                    return data.read_graph_from_disk(existing).await;
                }
                // Recovers a folder zipped from a live writer; its drop shuts it down.
                let graph = data.open_folder(existing.clone(), false).await?;
                data.serve_written(graph, existing).await
            }
            .await
            .map_err(|e| InsertionError::from_graph_err(&path, e))
        })
        .await
    }

    /// Grant only after opening the written graph, but before exposing it in the cache.
    /// The destination stays locked through rollback, so no later writer can be undone.
    async fn insert_prepared<E: From<InsertionError>, F>(
        &self,
        mut folder: ValidWriteableGraphFolder,
        grant: impl FnOnce() -> Result<(), E>,
        prepare: impl FnOnce(ValidWriteableGraphFolder) -> F,
    ) -> Result<(), E>
    where
        F: std::future::Future<Output = Result<GraphWithVectors, InsertionError>> + Send + 'static,
    {
        let key = folder.local_path().to_owned();
        let mut entry = self.inner.cache.take_active(&key).await;
        self.flush_graph(&mut entry).await;
        let pending = folder.pending_grant().map_err(InsertionError::from)?;
        let install = prepare(folder);
        // Blocking writes can outlive the request. Keep rollback with the installer
        // through reopen, then hand both back to the request for the grant.
        let (prepared, pending) = tokio::spawn(async move { (install.await, pending) })
            .await
            .expect("graph installation task failed");
        let result = prepared.map_err(E::from).and_then(|graph| {
            grant()?;
            Ok(graph)
        });
        let granted = result.is_ok();
        blocking_io(move || pending.complete(granted))
            .await
            .map_err(|e| InsertionError::from_inner(&key, e.into()))?;
        entry.insert(&key, result?)?;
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

        let mut entry = self.inner.cache.take_active(&key).await;
        self.flush_graph(&mut entry).await;
        blocking_io(move || {
            fs::remove_dir_all(graph_folder.root())?;
            fs::remove_file(dirty_file)?;
            Ok::<_, MutationErrorInner>(())
        })
        .await
        .map_err(|err| DeletionError::from_inner(path, err))?;
        self.notify_graph_mutated(path);
        Ok(())
    }

    /// Wait for readers outside the directory lock. If a reader reopened either
    /// graph before we acquired the lock, release it and retry with reloads held.
    async fn lock_move(
        &self,
        path: &str,
        new_path: &str,
        overwrite: bool,
    ) -> Result<LockedMove, GQLError> {
        let io_err = |e: io::Error| InsertionError::from_inner(new_path, e.into());
        let mut release_dst = overwrite;
        let mut came_back = None;
        loop {
            // A claim holder can need the directory lock to finish.
            drop(self.claim_lock(path).lock_owned().await);
            drop(self.claim_lock(new_path).lock_owned().await);
            self.check_write(path, GraphWrite::Other)?;
            self.check_write(new_path, GraphWrite::Other)?;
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
            // Always claim in path order before locking the directory.
            let (low, high) = (path.min(new_path), path.max(new_path));
            let Some(low_claim) = self.claim_graph(low) else {
                continue;
            };
            let high_claim = match self.claim_graph(high) {
                None if low != high => continue,
                claim => claim,
            };
            let work_dir = self.inner.work_dir.write().await;
            // The answer cannot change while the claims are held.
            self.check_write(path, GraphWrite::Other)?;
            self.check_write(new_path, GraphWrite::Other)?;
            let src = ExistingGraphFolder::try_from(work_dir.clone().into(), path)?
                .root()
                .to_path_buf();
            let dst = ValidPath::try_new(work_dir.to_path_buf(), new_path)?;
            let (is_graph, is_namespace) = (dst.is_graph(), dst.is_namespace());
            let dst = dst.into_path();
            let same = is_graph
                && fs::canonicalize(&dst).map_err(io_err)?
                    == fs::canonicalize(&src).map_err(io_err)?;
            if same && self.work_dir().move_retention().is_some() {
                return Err(PathValidationError::GraphExistsError(new_path.into()).into());
            }
            if is_namespace {
                return Err(PathValidationError::NamespaceExistsError(new_path.into()).into());
            }
            if is_graph && !same && !overwrite {
                return Err(PathValidationError::GraphExistsError(new_path.into()).into());
            }
            let source_loaded = self.is_cached(path);
            if !source_loaded && !self.is_cached(new_path) {
                return Ok(LockedMove {
                    work_dir,
                    claims: (low_claim, high_claim),
                    src,
                    dst,
                    replace: is_graph && !same,
                });
            }
            release_dst = true;
            came_back = Some(if source_loaded { path } else { new_path });
        }
    }

    /// Rename under the directory lock, or copy when an extension retains the source.
    /// A move-retention hook supplies the complete set of versions to transfer.
    /// Refuse an overwrite when retention is required but the source inventory is unavailable.
    pub(crate) async fn move_graph(
        &self,
        path: &str,
        new_path: &str,
        overwrite: bool,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let locked = self.lock_move(path, new_path, overwrite).await?;
        let retention = self.work_dir().move_retention();
        if locked.replace && self.work_dir().retains_overwrites() && retention.is_none() {
            return Err(GQLError::WriteUnsupported {
                graph: new_path.into(),
            });
        }
        let io_err = |e: io::Error| InsertionError::from_inner(new_path, e.into());
        let internal_err =
            |e: InternalPathValidationError| InsertionError::from_inner(new_path, e.into());
        let parent = locked
            .dst
            .parent()
            .ok_or_else(|| internal_err(InternalPathValidationError::MissingParent))?
            .to_owned();
        let held = locked.work_dir.clone();
        blocking_io(move || {
            let _held = held;
            create_dir_all_marked(&parent)
        })
        .await
        .map_err(internal_err)?;
        if let Some(hooks) = retention {
            let source = graph_name(path);
            let target = graph_name(new_path);
            hooks.move_graph(locked, &source, &target, granted).await?;
            self.notify_graph_mutated(path);
            self.notify_graph_mutated(new_path);
            return Ok(());
        }
        let LockedMove {
            work_dir,
            claims: _claims,
            src,
            dst,
            replace,
        } = locked;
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
            let mut entry = data.inner.cache.take_active(&key).await;
            if let Some(graph) = entry.graph() {
                data.wait_for_readers(graph).await;
                if let Err(err) = save_graph(graph.clone()).await {
                    graph.set_dirty(true);
                    return Err(err);
                }
                entry.clear();
            }
            Ok(())
        });
        let taken = taken.await.map_err(io::Error::other);
        let err = |err: MutationErrorInner| InsertionError::from_inner(path, err);
        taken.map_err(|e| err(e.into()))?.map_err(err)?;
        self.release_versions(path, |_| true).await;
        Ok(())
    }

    pub async fn delete_namespace(
        &self,
        namespace: Namespace,
        descendants: &[NamespacedItem],
    ) -> Result<(), GQLError> {
        let path = namespace.local_path();
        if path.is_empty() {
            return Err(DeletionError::PathValidation(PathValidationError::EmptyPath).into());
        }
        // The caller holds the work dir write lock, which a claim's holder may need: fail, never wait.
        let graphs = descendants.iter().filter_map(|item| match item {
            NamespacedItem::MetaGraph(g) => Some(g.local_path()),
            _ => None,
        });
        let claims = graphs
            .clone()
            .map(|graph| self.claim_graph(graph).ok_or_else(|| Self::claimed(graph)))
            .collect::<Result<Vec<_>, _>>()?;
        for graph in graphs.clone() {
            self.check_write(graph, GraphWrite::Other)?;
        }
        let mut notifications = Vec::new();
        for graph in graphs {
            self.release_graph(graph).await;
            notifications.push(self.mutation_notifier(graph));
        }

        // The worker owns the namespace write lock and graph claims until the
        // shared directory marker is gone, even if the caller disconnects.
        blocking_io(move || {
            let _claims = claims;
            let path = namespace.local_path();
            let root = namespace.current_dir();
            let remove = || {
                let dirty_file = mark_dirty(root)?;
                fs::remove_dir_all(root)?;
                fs::remove_file(dirty_file)?;
                Ok::<_, MutationErrorInner>(())
            };
            remove().map_err(|err| DeletionError::from_inner(path, err))?;
            for notification in notifications {
                notification.notify();
            }
            Ok(())
        })
        .await
    }

    pub async fn create_namespace(&self, path: &str) -> Result<(), InsertionError> {
        let work_dir = self.inner.work_dir.write().await;
        let target = validate_path_for_namespace_create(work_dir.to_path_buf(), path)?;
        blocking_io(move || {
            let _held = work_dir;
            create_dir_all_marked(&target)
        })
        .await
        .map_err(|err| InsertionError::from_inner(path, err.into()))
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
                if let Some(old) = current.vectors() {
                    old.retire(&vectors);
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

    /// Keep the cache entry and the caller's graph claim until the pointer
    /// change and policy notification finish, even if the request is cancelled.
    fn commit_activation<T>(
        &self,
        path: &str,
        commit: impl FnOnce() -> Result<T, GraphError>,
    ) -> Result<T, GraphError> {
        use tokio::runtime::{Handle, RuntimeFlavor};

        let result = match Handle::current().runtime_flavor() {
            RuntimeFlavor::MultiThread => tokio::task::block_in_place(commit),
            _ => commit(),
        }?;
        self.notify_graph_mutated(path);
        Ok(result)
    }

    /// Swaps the served graph: `prepare`, then `commit` on its folder, then serve the version the
    /// folder points to. The old graph is flushed first, once nothing holds it, unless the graph is
    /// read-only: then only the pointer moves and readers of the old version are never waited for.
    /// The graph `prepare` returns is served if writable, else dropped. Checks write permission.
    pub async fn replace_graph(
        &self,
        ctx: &Context<'_>,
        path: &str,
        prepare: impl std::future::Future<Output = Result<Option<MaterializedGraph>, GQLError>>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        self.replace_graph_unchecked(path, prepare, commit).await
    }

    /// [`Self::replace_graph`] without the caller's permission check.
    pub(crate) async fn replace_graph_unchecked(
        &self,
        path: &str,
        prepare: impl std::future::Future<Output = Result<Option<MaterializedGraph>, GQLError>>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        let root = folder.graph_folder().root().to_owned();

        if self.is_read_only(path) {
            if let Some(graph) = prepare.await? {
                // The writer's drop flushes: keep it off async workers.
                blocking_io(move || drop(graph)).await;
            }
            let data = self.clone();
            return self
                .inner
                .cache
                .insert_or_replace_with(path, |old| async move {
                    data.inner.cache.retire(old.as_ref());
                    // A handle opened before `set_writable(path, false)` may hold unsaved writes.
                    if let Some(old) = old.filter(|old| !old.core_graph().is_immutable()) {
                        blocking_io(move || old.persist()).await?;
                    }
                    data.commit_activation(path, || commit(&root))?;
                    Ok::<_, GQLError>(data.read_active_from_disk(folder).await?)
                })
                .await;
        }

        let mut entry = self.inner.cache.take_active(path).await;
        #[cfg(test)]
        pause::at(Gap::ReplacePreparing).await;
        let new_graph = prepare.await?;
        self.flush_graph(&mut entry).await;
        let active = self
            .commit_activation(path, || {
                commit(&root)?;
                Ok(root.active_version()?)
            })
            .map_err(|e| InsertionError::from_graph_err(path, e))?;
        let folder = folder
            .with_version(active)
            .map_err(|e| InsertionError::from_graph_err(path, e))?;
        let graph = match new_graph {
            Some(graph) => {
                let graph = GraphWithVectors::new(graph, None, folder);
                graph.set_dirty(false);
                graph
            }
            None => self
                .read_graph_from_disk(folder)
                .await
                .map_err(|e| InsertionError::from_graph_err(path, e))?,
        };
        Ok(entry.insert(path, graph)?)
    }

    /// Replaces the graph at `path` with `version` of its data folder, which becomes the active
    /// one. A read-only graph's version is opened first, so its readers are never waited for.
    pub async fn replace_graph_with_version(
        &self,
        path: &str,
        version: u32,
    ) -> Result<(), GQLError> {
        let commit = move |root: &Path| Ok(root.set_active_version(version)?);
        if !self.is_read_only(path) {
            let unprepared = async { Ok(None) };
            return self.replace_graph_unchecked(path, unprepared, commit).await;
        }
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?.with_version(version)?;
        let root = folder.graph_folder().root().to_owned();
        let new = self.read_graph_from_disk(folder.clone()).await?;
        let data = self.clone();
        self.inner
            .cache
            .insert_or_replace_with(path, |old| async move {
                data.inner.cache.retire(old.as_ref());
                // A handle opened before `set_writable(path, false)` may hold unsaved writes.
                let new = match old {
                    Some(old) if !old.core_graph().is_immutable() => {
                        drop(new);
                        blocking_io(move || old.persist()).await?;
                        data.read_graph_from_disk(folder).await?
                    }
                    _ => new,
                };
                data.commit_activation(path, || commit(&root))?;
                Ok::<_, GQLError>(new)
            })
            .await
    }

    /// Resolve the retained generation identified by `kept`. A rollback to
    /// `active` waits for readers before restoring the pointer. After commit
    /// (`None`), leave the active pointer alone and defer cleanup if readers
    /// still use the selected folders. Return false for a stale marker or
    /// deferred cleanup. A conflicting graph claim returns an error.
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
        let mut current = active.unwrap_or(folder.version());
        let root = folder.graph_folder().root().to_owned();
        drop(folder);
        let remove = Arc::new(remove);
        // Wait outside the directory lock. The selector can change while we wait,
        // e.g. when a pull finishes or a stage moves the active pointer.
        let (listing, listed_root) = (remove.clone(), root.clone());
        let mut doomed =
            blocking_io(move || listed_root.all_versions().map(|listed| listing(&listed)))
                .await
                .map_err(GraphError::from)?;
        loop {
            let removing = |v| v != current && doomed.contains(&v);
            if active.is_some() {
                self.release_versions(path, removing).await;
            } else if !self.inner.cache.release_versions(path, removing) {
                return Ok(false);
            }
            let claim = self.claim_graph(path).ok_or_else(|| Self::claimed(path))?;
            if evict {
                self.flush_graph(&mut self.inner.cache.take_active(path).await)
                    .await;
                #[cfg(test)]
                pause::at(Gap::UndoEvicted).await;
            }
            let work_dir = self.replacing_claimed(claim).await;
            if evict && self.inner.cache.contains_key(path) {
                continue;
            }
            let pointer = root.active_version().map_err(GraphError::from)?;
            let target = active.unwrap_or(pointer);
            current = target;
            if !evict && pointer != target {
                evict = true;
                continue;
            }
            let folder = GraphFolder::from(root.clone());
            let (data, key, select) = (self.clone(), path.to_owned(), remove.clone());
            // The worker keeps both locks even if the caller cancels. Only remove
            // the exact versions checked here. A newly pinned version needs another pass.
            let result = blocking_io(move || {
                let _held = work_dir;
                let listed = folder.all_versions().map_err(GraphError::from)?;
                let selected = select(&listed);
                let removing = |v| v != target && selected.contains(&v);
                if !data.inner.cache.release_versions(&key, removing) {
                    return Ok::<_, GraphError>(Err(selected));
                }
                let resolved = folder.resolve_replaced(kept, target, |_| selected.clone())?;
                data.notify_graph_mutated(&key);
                Ok(Ok(resolved))
            })
            .await?;
            match result {
                Ok(resolved) => return Ok(resolved),
                Err(_) if active.is_none() => return Ok(false),
                Err(selected) => doomed = selected,
            }
        }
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
        GraphWithVectors::read_from_folder(
            &folder,
            #[cfg(feature = "vectors")]
            &cache,
            args,
            read_only,
        )
        .await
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
    async fn flush_graph(&self, entry: &mut ActiveEntry<'_>) {
        if let Some(graph) = entry.graph() {
            self.wait_for_readers(graph).await;
            if !graph.core_graph().is_immutable() {
                let graph = graph.clone();
                let _ = blocking_flush(move || {
                    if let Err(e) = graph.graph().flush() {
                        error!(
                            "Failed to flush old graph {} before replacing: {e}",
                            graph.folder().local_path()
                        )
                    }
                })
                .await;
            }
            entry.clear();
        }
    }

    async fn wait_for_readers(&self, graph: &GraphWithVectors) {
        graph.wait_for_handles().await;
        let path = graph.folder().local_path();
        let version = graph.folder().version();
        // Storage views do not signal when they drop.
        let mut wait = READER_POLL_MIN;
        let mut waited = Duration::ZERO;
        loop {
            // Each time round: a view the policy was still caching when this started lands in
            // its cache later.
            self.inner.cache.release_policy_views(path, version);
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

#[cfg(test)]
mod move_tests;

#[cfg(test)]
pub(crate) mod data_tests;
