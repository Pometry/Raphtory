use crate::{
    auth_policy::AuthorizationPolicy,
    data::{InsertionError, MutationErrorInner},
    graph::GraphWithVectors,
    paths::{canonical_path, ValidGraphPaths},
    rayon::EVICT_POOL,
};
use quick_cache::{
    sync::{Cache, EntryAction, EntryResult},
    DefaultHashBuilder, Lifecycle, UnitWeighter,
};
use std::{
    future::Future,
    sync::{Arc, OnceLock, Weak},
};
use tracing::{debug, error, warn};

/// A graph's path and version; `None` is the active version.
type GraphKey = (String, Option<u32>);

// Keyed by the canonical path: "g/" is the graph "g", never a second entry.
fn key(path: &str, version: Option<u32>) -> GraphKey {
    (canonical_path(path).into_owned(), version)
}

fn active(path: &str) -> GraphKey {
    key(path, None)
}

/// Keeps graphs that are in use or unflushed, and tells the policy when one is evicted.
// Weak: the policy holds the `DataInner` that owns this cache, so an Arc would be a cycle.
#[derive(Default, Clone)]
pub struct ArcPinned {
    policy: Arc<OnceLock<Weak<dyn AuthorizationPolicy>>>,
}

fn flush_graph(val: GraphWithVectors) {
    if let Err(e) = val.persist() {
        error!("Failed to flush graph {}: {e}", val.folder().local_path())
    }
}

impl Lifecycle<GraphKey, GraphWithVectors> for ArcPinned {
    type RequestState = ();

    #[inline]
    fn is_pinned(&self, _key: &GraphKey, val: &GraphWithVectors) -> bool {
        if val.ref_count() > 1 {
            return true;
        }

        if val.is_dirty() {
            if !val.is_flushing() {
                let graph = val.clone();
                EVICT_POOL.spawn(move || {
                    debug!("Flushing graph {}", graph.folder().local_path());
                    flush_graph(graph);
                })
            }
            return true;
        }

        val.is_flushing()
    }

    #[inline]
    fn on_evict(&self, _state: &mut Self::RequestState, key: GraphKey, graph: GraphWithVectors) {
        debug_assert_eq!(
            graph.ref_count(),
            1,
            "We should have the only reference to the graph on eviction"
        );
        debug_assert!(!graph.is_dirty(), "Graph should be clean on eviction");
        debug_assert!(
            !graph.is_flushing(),
            "Graph should be already flushed on eviction"
        );
        // Views the policy cached over this graph would otherwise keep its storage in memory.
        if let Some(policy) = self.policy.get().and_then(Weak::upgrade) {
            policy.on_graph_evicted(&key.0, graph.folder().version());
        }

        debug!(
            "Graph {} removed from cache (clean)",
            graph.folder().local_path()
        );
    }
}

pub struct GraphCache {
    cache: Cache<GraphKey, GraphWithVectors, UnitWeighter, DefaultHashBuilder, ArcPinned>,
    evictions: ArcPinned,
}

impl GraphCache {
    pub fn new(items_capacity: usize) -> Self {
        let evictions = ArcPinned::default();
        let cache = Cache::with(
            items_capacity,
            items_capacity as u64,
            Default::default(),
            Default::default(),
            evictions.clone(),
        );
        Self { cache, evictions }
    }

    /// Report evictions to `policy` from now on. Only the first policy set is kept.
    pub fn set_auth_policy(&self, policy: &Arc<dyn AuthorizationPolicy>) {
        if self.evictions.policy.set(Arc::downgrade(policy)).is_err() {
            warn!("an authorization policy is already receiving graph evictions; ignoring another");
        }
    }

    /// Get item for key if it is cached
    pub fn get(&self, key: &str) -> Option<GraphWithVectors> {
        self.cache.get(&active(key))
    }

    /// The cached `version` of the graph at `path`, if it is cached as an old version.
    pub fn get_version(&self, path: &str, version: u32) -> Option<GraphWithVectors> {
        self.cache.get(&key(path, Some(version)))
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.cache.contains_key(&active(key))
    }

    pub fn iter(&self) -> impl Iterator<Item = (GraphKey, GraphWithVectors)> + use<'_> {
        self.cache.iter()
    }

    /// Drops the cached old versions of a graph being deleted or replaced. Nothing on disk is
    /// touched; holders keep their handles.
    pub fn forget_versions(&self, path: &str) {
        let path = canonical_path(path);
        self.cache.retain(|(p, v), _| p.as_str() != &*path || v.is_none());
    }

    /// Get item for key. If the item is not found, insert it using the provided future
    pub async fn get_or_insert<E>(
        &self,
        key: &str,
        with: impl Future<Output = Result<GraphWithVectors, E>>,
    ) -> Result<GraphWithVectors, E> {
        self.cache.get_or_insert_async(&active(key), with).await
    }

    /// [`Self::get_or_insert`] for an old `version` of the graph at `path`.
    pub async fn get_or_insert_version<E>(
        &self,
        path: &str,
        version: u32,
        with: impl Future<Output = Result<GraphWithVectors, E>>,
    ) -> Result<GraphWithVectors, E> {
        self.cache
            .get_or_insert_async(&key(path, Some(version)), with)
            .await
    }

    /// clear all items from the cache, flushing them if needed
    pub fn flush_and_clear(&self) {
        for (_, graph) in self.cache.drain() {
            flush_graph(graph);
        }
    }

    /// Insert a new item into the cache, replacing an existing item if it exists
    /// The closure to create the new graph is invoked while holding a guard for the cache key
    pub async fn insert_or_replace_with<E, F>(
        &self,
        key: &str,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> Result<(), E>
    where
        F: Future<Output = Result<GraphWithVectors, E>>,
        E: From<InsertionError>,
    {
        let cache_guard = self
            .cache
            .entry_async(&active(key), |_, _| EntryAction::<()>::ReplaceWithGuard)
            .await;
        let (guard, old_graph) = match cache_guard {
            EntryResult::Replaced(guard, old_graph) => (guard, Some(old_graph)),
            EntryResult::Vacant(guard) => (guard, None),
            _ => {
                unreachable!()
            }
        };
        let new_graph = with(old_graph).await?;
        guard
            .insert(new_graph)
            .map_err(|_| InsertionError::Insertion {
                graph: key.to_string(),
                error: MutationErrorInner::CacheReplacementError,
            })?;
        Ok(())
    }

    /// remove a graph from the cache, locking the cache entry until the future has completed.
    /// if the graph exists, it is passed as input to the closure.
    pub async fn invalidate_with<E, F>(
        &self,
        key: &str,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> E
    where
        F: Future<Output = E>,
    {
        self.invalidate_key_with(active(key), with).await
    }

    /// [`Self::invalidate_with`] for the cached old `version` of the graph at `path`.
    pub async fn invalidate_version_with<E, F>(
        &self,
        path: &str,
        version: u32,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> E
    where
        F: Future<Output = E>,
    {
        self.invalidate_key_with(key(path, Some(version)), with)
            .await
    }

    async fn invalidate_key_with<E, F>(
        &self,
        key: GraphKey,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> E
    where
        F: Future<Output = E>,
    {
        let guard = self
            .cache
            .entry_async(&key, |_, _| EntryAction::<()>::ReplaceWithGuard)
            .await;

        match guard {
            EntryResult::Replaced(_guard, graph) => with(Some(graph)).await,
            _ => with(None).await,
        }
    }
}
