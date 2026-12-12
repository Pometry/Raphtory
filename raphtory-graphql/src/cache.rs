use crate::{
    auth_policy::AuthorizationPolicy,
    data::{InsertionError, MutationErrorInner},
    graph::GraphWithVectors,
    paths::ValidGraphPaths,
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

impl ArcPinned {
    /// Has the policy drop the views it cached over the graph at `key`, which would otherwise
    /// keep its storage in memory.
    fn release_policy_views(&self, key: &str) {
        if let Some(policy) = self.policy.get().and_then(Weak::upgrade) {
            policy.on_graph_evicted(key);
        }
    }

    /// Whether a view of `graph`, cached at `key`, is left once the policy has dropped the ones
    /// it cached. Those are not readers: without them the graph may be free.
    fn has_readers(&self, key: &str, graph: &GraphWithVectors) -> bool {
        graph.has_readers() && {
            self.release_policy_views(key);
            graph.has_readers()
        }
    }
}

impl Lifecycle<String, GraphWithVectors> for ArcPinned {
    type RequestState = ();

    #[inline]
    fn is_pinned(&self, key: &String, val: &GraphWithVectors) -> bool {
        // Writes go through the handle and reads through views of the graph, so both are checked.
        if val.ref_count() > 1 || self.has_readers(key, val) {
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
    fn on_evict(&self, _state: &mut Self::RequestState, _key: String, graph: GraphWithVectors) {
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
        debug_assert!(
            !graph.has_readers(),
            "No view of the graph should be left on eviction"
        );

        debug!(
            "Graph {} removed from cache (clean)",
            graph.folder().local_path()
        );
    }
}

pub struct GraphCache {
    cache: Cache<String, GraphWithVectors, UnitWeighter, DefaultHashBuilder, ArcPinned>,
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

    /// Has the policy drop the views it cached over the graph at `key`.
    pub(crate) fn release_policy_views(&self, key: &str) {
        self.evictions.release_policy_views(key)
    }

    /// Get item for key if it is cached
    pub fn get(&self, key: &str) -> Option<GraphWithVectors> {
        self.cache.get(key)
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.cache.contains_key(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (String, GraphWithVectors)> + use<'_> {
        self.cache.iter()
    }

    /// Get item for key. If the item is not found, insert it using the provided future
    pub async fn get_or_insert<E>(
        &self,
        key: &str,
        with: impl Future<Output = Result<GraphWithVectors, E>>,
    ) -> Result<GraphWithVectors, E> {
        self.cache.get_or_insert_async(key, with).await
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
            .entry_async(key, |_, _| EntryAction::<()>::ReplaceWithGuard)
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

    /// Takes the graph at `key` out of the cache if `with` succeeds on it. When `with` fails, the
    /// graph it gives back is put back under the same guard, so no load of the key runs between.
    pub(crate) async fn remove_with<E, F>(
        &self,
        key: &str,
        with: impl FnOnce(GraphWithVectors) -> F,
    ) -> Result<(), E>
    where
        F: Future<Output = Result<(), (E, GraphWithVectors)>>,
    {
        let guard = self
            .cache
            .entry_async(key, |_, _| EntryAction::<()>::ReplaceWithGuard)
            .await;
        let EntryResult::Replaced(guard, graph) = guard else {
            return Ok(());
        };
        let (error, graph) = match with(graph).await {
            Ok(()) => return Ok(()),
            Err(failed) => failed,
        };
        let _ = guard.insert(graph);
        Err(error)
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
        let guard = self
            .cache
            .entry_async(key, |_, _| EntryAction::<()>::ReplaceWithGuard)
            .await;

        match guard {
            EntryResult::Replaced(_guard, graph) => with(Some(graph)).await,
            _ => with(None).await,
        }
    }
}
