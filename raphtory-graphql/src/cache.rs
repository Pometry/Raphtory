use crate::{
    auth_policy::AuthorizationPolicy,
    data::{InsertionError, MutationErrorInner},
    graph::GraphWithVectors,
    paths::ValidGraphPaths,
    rayon::EVICT_POOL,
};
use quick_cache::{
    sync::{Cache, EntryAction, EntryResult, PlaceholderGuard},
    DefaultHashBuilder, Lifecycle, UnitWeighter,
};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock, Weak,
    },
};
use tracing::{debug, error, warn};

#[derive(Clone, Eq, PartialEq, Hash)]
enum Slot {
    Active,
    Version(u32),
    // Multiple handles of the same version can outlive successive activations.
    Retired(u64),
}

type GraphKey = (String, Slot);

fn active(path: &str) -> GraphKey {
    (path.to_owned(), Slot::Active)
}

/// Keeps graphs that are in use or unflushed, and tells the policy when one is evicted.
// Weak: the policy holds the `DataInner` that owns this cache, so an Arc would be a cycle.
#[derive(Default, Clone)]
pub struct ArcPinned {
    policy: Arc<OnceLock<Weak<dyn AuthorizationPolicy>>>,
}

fn flush_graph(val: GraphWithVectors) {
    if let Err(e) = val.persist_cached() {
        error!("Failed to flush graph {}: {e}", val.folder().local_path())
    }
}

impl ArcPinned {
    /// Has the policy drop the views it cached over `version` of the graph at `path`, which would
    /// otherwise keep its storage in memory.
    fn release_policy_views(&self, path: &str, version: u32) {
        if let Some(policy) = self.policy.get().and_then(Weak::upgrade) {
            policy.on_graph_evicted(path, version);
        }
    }

    /// Whether a view of `graph`, cached at `path`, is left once the policy has dropped the ones
    /// it cached. Those are not readers: without them the graph may be free.
    fn has_readers(&self, path: &str, graph: &GraphWithVectors) -> bool {
        graph.has_readers() && {
            self.release_policy_views(path, graph.folder().version());
            graph.has_readers()
        }
    }
}

impl Lifecycle<GraphKey, GraphWithVectors> for ArcPinned {
    type RequestState = ();

    #[inline]
    fn is_pinned(&self, key: &GraphKey, val: &GraphWithVectors) -> bool {
        // Writes go through the handle and reads through views of the graph, so both are checked.
        if val.ref_count() > 1 || self.has_readers(&key.0, val) {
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
    fn on_evict(&self, _state: &mut Self::RequestState, _key: GraphKey, graph: GraphWithVectors) {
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

    /// Has the policy drop the views it cached over `version` of the graph at `path`.
    pub(crate) fn release_policy_views(&self, path: &str, version: u32) {
        self.evictions.release_policy_views(path, version)
    }

    /// Get item for key if it is cached
    pub fn get(&self, key: &str) -> Option<GraphWithVectors> {
        self.cache.get(&active(key))
    }

    /// The cached `version` of the graph at `path`, if it is cached as an old version.
    pub(crate) fn get_version(&self, path: &str, version: u32) -> Option<GraphWithVectors> {
        self.cache.get(&(path.to_owned(), Slot::Version(version)))
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.cache.contains_key(&active(key))
    }

    pub fn iter(
        &self,
    ) -> impl Iterator<Item = ((String, Option<u32>), GraphWithVectors)> + use<'_> {
        self.cache.iter().map(|((path, slot), graph)| {
            let version = (!matches!(slot, Slot::Active)).then(|| graph.folder().version());
            ((path, version), graph)
        })
    }

    /// Keep former active handles visible to deletion, but never serve them again.
    /// Ordinary cache eviction releases them when the last reader finishes.
    pub(crate) fn retire(&self, old: Option<&GraphWithVectors>) {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        if let Some(graph) = old.filter(|g| g.ref_count() > 1 || g.has_readers()) {
            let slot = Slot::Retired(NEXT.fetch_add(1, Ordering::Relaxed));
            self.cache.insert(
                (graph.folder().local_path().to_owned(), slot),
                graph.clone(),
            );
        }
    }

    /// Stop serving historical versions when a graph becomes writable.
    /// This does not wait for readers. Use `release_versions` before deleting files.
    pub(crate) fn forget_versions(&self, path: &str) {
        // Publish the retired handle before removing its lookup key. A concurrent
        // delete must never miss a reader between those two operations.
        for (key, graph) in self.cache.iter() {
            if key.0 == path && matches!(key.1, Slot::Version(_)) {
                self.retire(Some(&graph));
                self.cache
                    .remove_if(&key, |cached| cached.same_handle(&graph));
            }
        }
    }

    /// Remove idle historical versions atomically with the reader check. A cancelled
    /// delete must leave handles still in use discoverable by the next delete.
    pub(crate) fn release_versions(&self, path: &str, remove: impl Fn(u32) -> bool) -> bool {
        let released = std::cell::Cell::new(true);
        self.cache.retain(|key, graph| {
            if key.0 != path || matches!(key.1, Slot::Active) || !remove(graph.folder().version()) {
                return true;
            }
            let pinned = self.evictions.is_pinned(key, graph);
            if pinned {
                released.set(false);
            }
            pinned
        });
        released.get()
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
    pub(crate) async fn get_or_insert_version<E>(
        &self,
        path: &str,
        version: u32,
        with: impl Future<Output = Result<GraphWithVectors, E>>,
    ) -> Result<GraphWithVectors, E> {
        self.cache
            .get_or_insert_async(&(path.to_owned(), Slot::Version(version)), with)
            .await
    }

    /// clear all items from the cache, flushing them if needed
    pub fn flush_and_clear(&self) {
        for (_, graph) in self.cache.drain() {
            flush_graph(graph);
        }
    }

    /// Temporarily remove the active handle and block reloads until the guard drops.
    pub(crate) async fn take_active(&self, key: &str) -> ActiveEntry<'_> {
        let entry = self
            .cache
            .entry_async(&active(key), |_, _| EntryAction::<()>::ReplaceWithGuard)
            .await;
        let (guard, graph) = match entry {
            EntryResult::Replaced(guard, graph) => (guard, Some(graph)),
            EntryResult::Vacant(guard) => (guard, None),
            _ => unreachable!(),
        };
        ActiveEntry {
            guard: Some(guard),
            graph,
        }
    }

    /// Remove the active graph and keep its cache key locked until the callback returns.
    pub async fn invalidate_with<E, F>(
        &self,
        key: &str,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> E
    where
        F: Future<Output = E>,
    {
        let mut entry = self.take_active(key).await;
        with(entry.graph.take()).await
    }

    /// The caller takes responsibility for the old handle, e.g. by retiring it.
    pub async fn insert_or_replace_with<E, F>(
        &self,
        key: &str,
        with: impl FnOnce(Option<GraphWithVectors>) -> F,
    ) -> Result<(), E>
    where
        F: Future<Output = Result<GraphWithVectors, E>>,
        E: From<InsertionError>,
    {
        let mut entry = self.take_active(key).await;
        let graph = with(entry.graph.take()).await?;
        entry.insert(key, graph)?;
        Ok(())
    }
}

type ActiveGuard<'a> =
    PlaceholderGuard<'a, GraphKey, GraphWithVectors, UnitWeighter, DefaultHashBuilder, ArcPinned>;

/// Restore the handle under the same cache guard if preparation fails or a
/// caller goes away while readers are draining. Clear it before changing disk.
pub(crate) struct ActiveEntry<'a> {
    guard: Option<ActiveGuard<'a>>,
    graph: Option<GraphWithVectors>,
}

impl ActiveEntry<'_> {
    pub(crate) fn graph(&self) -> Option<&GraphWithVectors> {
        self.graph.as_ref()
    }

    pub(crate) fn clear(&mut self) {
        self.graph = None;
    }

    pub(crate) fn insert(
        mut self,
        key: &str,
        graph: GraphWithVectors,
    ) -> Result<(), InsertionError> {
        self.guard
            .take()
            .unwrap()
            .insert(graph)
            .map_err(|_| InsertionError::Insertion {
                graph: key.to_string(),
                error: MutationErrorInner::CacheReplacementError,
            })
    }
}

impl Drop for ActiveEntry<'_> {
    fn drop(&mut self) {
        if let (Some(guard), Some(graph)) = (self.guard.take(), self.graph.take()) {
            if guard.insert(graph).is_err() {
                error!("Failed to restore graph after interrupted replacement");
            }
        }
    }
}

#[tokio::test]
async fn drop_and_eviction_skip_clean_graphs() {
    use crate::{config::app_config::AppConfigBuilder, data::Data, test_support::graph_with_nodes};
    use raphtory::{db::api::view::internal::InternalStorageOps, prelude::*};
    use raphtory_api::core::storage::graph_folder::{GraphFolder, GraphPaths};
    use std::{fs, time::Duration};
    use tokio::time::timeout;
    for evict in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let modified = |name: &str| {
            fs::metadata(tmp.path().join(name))
                .unwrap()
                .modified()
                .unwrap()
        };
        for name in ["dirty", "clean"] {
            graph_with_nodes(2).encode(tmp.path().join(name)).unwrap();
        }
        let before = [modified("dirty"), modified("clean")];
        let config = AppConfigBuilder::new().with_cache_capacity(2).build();
        let data = Data::new(tmp.path(), &config, Default::default());
        let dirty = data.get_graph_unchecked("dirty").await.unwrap();
        let clean = data.get_graph_unchecked("clean").await.unwrap();
        assert!(!dirty.is_dirty());
        assert!(!clean.is_dirty());
        dirty.add_node(1, 3, NO_PROPS, None, None).unwrap();
        dirty.set_dirty(true);
        assert!(dirty.is_dirty());
        let disk = dirty.graph().disk_storage_path().is_some();
        if evict {
            // Fail the eviction worker once. The cache must keep the dirty
            // handle so the next eviction attempt can retry its flush.
            let current = tmp.path().join("dirty/data0");
            let saved = tmp.path().join("saved");
            fs::rename(&current, &saved).unwrap();
            fs::write(&current, b"not a directory").unwrap();
            flush_graph(dirty.clone());
            assert!(dirty.is_dirty());
            fs::remove_file(&current).unwrap();
            fs::rename(&saved, &current).unwrap();

            // Use the actual eviction predicate without depending on the
            // cache replacement algorithm to pick a particular victim.
            drop((dirty, clean));
            let cache = &data.inner.cache;
            timeout(Duration::from_secs(10), async {
                while !cache.cache.is_empty() {
                    cache
                        .cache
                        .retain(|key, graph| cache.evictions.is_pinned(key, graph));
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        } else {
            drop(data);
        }
        if disk {
            assert_ne!(modified("dirty"), before[0]);
            assert_eq!(modified("clean"), before[1]);
        }
        for (name, count) in [("dirty", 3), ("clean", 2)] {
            let meta = GraphFolder::from(&tmp.path().join(name))
                .read_graph_meta()
                .unwrap();
            assert_eq!(meta.meta.node_count, count, "{name}, evict={evict}");
        }
    }
}
