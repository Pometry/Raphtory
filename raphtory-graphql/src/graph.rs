use crate::{
    data::ReadOnlyGraphs,
    paths::{ExistingGraphFolder, UnlockedGraphFolder, ValidGraphPaths},
    rayon::blocking_load,
};
use raphtory::{
    core::entities::nodes::node_ref::AsNodeRef,
    db::{
        api::{
            storage::storage::Args,
            view::{
                internal::{
                    InheritEdgeHistoryFilter, InheritNodeHistoryFilter, InheritStorageOps, Static,
                },
                Base, InheritViewOps, MaterializedGraph,
            },
        },
        graph::{edge::EdgeView, node::NodeView},
    },
    errors::{GraphError, GraphResult},
    prelude::{AdditionOps, EdgeViewOps, StableDecode},
};
use raphtory_api::core::storage::graph_folder::GraphPaths;
use raphtory_storage::{
    core_ops::{CoreGraphOps, InheritCoreGraphOps},
    layer_ops::InheritLayerOps,
    mutation::InheritMutationOps,
};
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::Notify;
use tracing::debug;

#[cfg(feature = "vectors")]
use {
    raphtory_vectors::{storage::LazyDiskVectorCache, vectorised_graph::VectorisedGraph},
    tracing::error,
};

/// The element stored in the optional vectors slot of a graph. With the
/// `vectors` feature this is a real `VectorisedGraph`; without it the slot is
/// uninhabited so it is always empty, keeping `GraphWithVectors` and all its
/// call sites identical across both builds.
#[cfg(feature = "vectors")]
pub type GraphVectors = VectorisedGraph<MaterializedGraph>;
#[cfg(not(feature = "vectors"))]
pub type GraphVectors = ();

#[derive(Clone)]
pub struct GraphWithVectors {
    inner: Arc<GraphWithVectorsInner>,
    // Must stay after `inner`: fields drop in order, so `into_inner` is woken only once this
    // handle no longer holds the graph.
    released: Released,
}

/// Wakes [`GraphWithVectors::into_inner`] when a handle to the graph is dropped.
#[derive(Clone, Default)]
struct Released(Arc<Notify>);

impl Drop for Released {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

pub struct GraphWithVectorsInner {
    pub graph: MaterializedGraph,
    pub vectors: Option<GraphVectors>,
    pub folder: UnlockedGraphFolder,
    pub is_dirty: AtomicBool,
    pub is_flushing: AtomicBool,
    pub plugin_data: PluginData,
    /// How many handles to the storage of `graph` this struct holds itself.
    own_storage_refs: usize,
}

impl GraphWithVectorsInner {
    /// Whether anything else holds the graph or a view of it. Anything that keeps a view for as
    /// long as the graph is served must be counted in `own_storage_refs`, or the graph is never
    /// evicted.
    pub fn has_readers(&self) -> bool {
        self.graph.storage_ref_count() > self.own_storage_refs
    }
}

/// Values server plugins keep for one served graph, one per type, dropped when the server drops
/// the graph.
///
/// A value must not hold the graph or a view of it: the graph would count as being read for as
/// long as it is served, so it would never be evicted, and deleting it would wait forever.
#[derive(Clone, Default)]
pub struct PluginData(Arc<Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>>);

impl PluginData {
    /// The value of type `T`, made by `init` on first use.
    pub fn get_or_init<T: Any + Send + Sync>(&self, init: impl FnOnce() -> T) -> Arc<T> {
        let mut values = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let value = values
            .entry(TypeId::of::<T>())
            .or_insert_with(|| Arc::new(init()));
        value.clone().downcast().expect("keyed by its type")
    }
}

impl GraphWithVectors {
    pub fn new(
        graph: MaterializedGraph,
        vectors: Option<GraphVectors>,
        folder: ExistingGraphFolder,
    ) -> Self {
        let inner = Arc::new(GraphWithVectorsInner {
            // the graph, and the clone of it the vector index was built over
            own_storage_refs: 1 + usize::from(vectors.is_some()),
            graph,
            vectors,
            folder: folder.unlock(),
            is_dirty: AtomicBool::new(false),
            is_flushing: AtomicBool::new(false),
            plugin_data: PluginData::default(),
        });
        Self {
            inner,
            released: Released::default(),
        }
    }

    pub fn plugin_data(&self) -> &PluginData {
        &self.inner.plugin_data
    }

    /// Waits until every other handle to the graph is dropped, then returns the graph.
    pub async fn into_inner(self) -> GraphWithVectorsInner {
        let Self {
            mut inner,
            released,
        } = self;
        loop {
            // Created before the check, so a handle dropped right after it still wakes us.
            let handle_dropped = released.0.notified();
            match Arc::try_unwrap(inner) {
                Ok(inner) => return inner,
                Err(shared) => inner = shared,
            }
            handle_dropped.await;
        }
    }

    /// The only handle to a graph that [`Self::into_inner`] gave up.
    pub(crate) fn from_inner(inner: GraphWithVectorsInner) -> Self {
        Self {
            inner: Arc::new(inner),
            released: Released::default(),
        }
    }

    /// Swap in a read-only handle for the graph. No-op with a warning if the inner
    /// state is unexpectedly shared (only call right after construction).
    pub(crate) fn into_read_only(self) -> Self {
        match Arc::try_unwrap(self.inner) {
            Ok(mut inner) => {
                inner.graph = inner.graph.read_only();
                // a new handle: the vector index keeps the one it was built over
                inner.own_storage_refs = 1;
                Self {
                    inner: Arc::new(inner),
                    released: self.released,
                }
            }
            Err(inner) => {
                tracing::warn!("graph handle shared during load; serving it without read-only");
                Self {
                    inner,
                    released: self.released,
                }
            }
        }
    }

    pub fn graph(&self) -> &MaterializedGraph {
        &self.inner.graph
    }

    pub fn vectors(&self) -> Option<&GraphVectors> {
        self.inner.vectors.as_ref()
    }

    pub fn folder(&self) -> &UnlockedGraphFolder {
        &self.inner.folder
    }
    pub fn set_dirty(&self, is_dirty: bool) {
        self.inner.is_dirty.store(is_dirty, Ordering::Release);
    }

    pub fn is_dirty(&self) -> bool {
        self.inner.is_dirty.load(Ordering::Acquire)
    }

    pub fn is_flushing(&self) -> bool {
        self.inner.is_flushing.load(Ordering::Acquire)
    }

    pub fn set_flushing(&self, is_flushing: bool) {
        self.inner.is_flushing.store(is_flushing, Ordering::Release)
    }

    pub fn ref_count(&self) -> usize {
        Arc::strong_count(&self.inner)
    }

    /// See [`GraphWithVectorsInner::has_readers`].
    pub fn has_readers(&self) -> bool {
        self.inner.has_readers()
    }

    /// Flush in-memory writes to the storage engine and rewrite the on-disk
    /// metadata sidecar, so cache-miss namespace listings report accurate
    /// counts. The dirty flag is cleared up front so a mutation racing the
    /// flush re-marks the graph dirty. Both steps are attempted independently
    /// and the first error is returned; callers decide whether a failure
    /// should re-mark the graph dirty for a later retry.
    pub fn persist(&self) -> Result<(), GraphError> {
        let graph = self.graph();
        let is_immutable = graph.core_graph().is_immutable();
        if !is_immutable {
            self.set_flushing(true);
            self.set_dirty(false);
            let flushed = graph.flush();
            let written = self
                .folder()
                .replace_graph_data(self.graph().clone())
                .map_err(|e| GraphError::ExternalError(Arc::new(e)));
            self.set_flushing(false);
            flushed.and(written)
        } else {
            Ok(())
        }
    }

    /// Generates and stores embeddings for a batch of nodes, using the caller's `api_key` if given.
    pub(crate) async fn update_node_embeddings<T: AsNodeRef>(
        &self,
        nodes: Vec<T>,
        api_key: Option<String>,
    ) -> GraphResult<()> {
        #[cfg(feature = "vectors")]
        if let Some(vectors) = &self.inner.vectors {
            vectors.with_api_key(api_key).update_nodes(nodes).await?;
        }
        #[cfg(not(feature = "vectors"))]
        let _ = (nodes, api_key);

        Ok(())
    }

    /// Generates and stores embeddings for a batch of edges, using the caller's `api_key` if given.
    pub(crate) async fn update_edge_embeddings<T: AsNodeRef>(
        &self,
        edges: Vec<(T, T)>,
        api_key: Option<String>,
    ) -> GraphResult<()> {
        #[cfg(feature = "vectors")]
        if let Some(vectors) = &self.inner.vectors {
            vectors.with_api_key(api_key).update_edges(edges).await?;
        }
        #[cfg(not(feature = "vectors"))]
        let _ = (edges, api_key);

        Ok(())
    }

    pub(crate) async fn read_from_folder(
        folder: &ExistingGraphFolder,
        #[cfg(feature = "vectors")] cache: &LazyDiskVectorCache,
        args: Args,
        access: &ReadOnlyGraphs,
    ) -> Result<Self, GraphError> {
        let read_only = access.is_read_only(folder.local_path());
        let snapshot = matches!(access, ReadOnlyGraphs::Snapshots);
        let folder_clone = folder.clone();
        let graph_folder = folder.graph_folder();
        let graph = if graph_folder.read_graph_meta()?.meta.is_diskgraph {
            blocking_load(move || {
                if snapshot {
                    MaterializedGraph::load_read_only_with_config(folder_clone.graph_folder(), args)
                } else {
                    MaterializedGraph::load_with_config(folder_clone.graph_folder(), args)
                }
            })
            .await?
        } else {
            blocking_load(move || {
                MaterializedGraph::decode_with_config(folder_clone.graph_folder(), args)
            })
            .await?
        };

        // Before the index is built, so the index is over the handle that is served and a search
        // counts as a reader of it.
        let graph = if read_only { graph.read_only() } else { graph };

        #[cfg(feature = "vectors")]
        let vectors = {
            let vectors_path = folder.vectors_path()?;
            if !vectors_path.try_exists()? {
                None
            } else if snapshot {
                Some(VectorisedGraph::read_snapshot(&vectors_path, graph.clone(), cache).await?)
            } else {
                match VectorisedGraph::read_from_path(&vectors_path, graph.clone(), cache).await {
                    Ok(vectors) => Some(vectors),
                    Err(error) => {
                        error!(
                            "Could not load the vectors of graph {}: {error}",
                            folder.local_path()
                        );
                        None
                    }
                }
            }
        };

        #[cfg(not(feature = "vectors"))]
        let vectors = None;

        debug!("Graph loaded = {}", folder.local_path());

        Ok(Self::new(graph, vectors, folder.clone()))
    }
}

impl Base for GraphWithVectors {
    type Base = MaterializedGraph;
    #[inline]
    fn base(&self) -> &Self::Base {
        &self.inner.graph
    }
}

impl Static for GraphWithVectors {}

impl InheritViewOps for GraphWithVectors {}

impl InheritCoreGraphOps for GraphWithVectors {}

impl InheritLayerOps for GraphWithVectors {}

impl InheritNodeHistoryFilter for GraphWithVectors {}

impl InheritEdgeHistoryFilter for GraphWithVectors {}

impl InheritMutationOps for GraphWithVectors {}

impl InheritStorageOps for GraphWithVectors {}

pub(crate) trait UpdateEmbeddings {
    async fn update_embeddings(&self, api_key: Option<String>) -> GraphResult<()>;
}

impl UpdateEmbeddings for NodeView<'static, GraphWithVectors> {
    async fn update_embeddings(&self, api_key: Option<String>) -> GraphResult<()> {
        self.graph
            .update_node_embeddings(vec![self.node], api_key)
            .await
    }
}

impl UpdateEmbeddings for EdgeView<GraphWithVectors> {
    async fn update_embeddings(&self, api_key: Option<String>) -> GraphResult<()> {
        self.graph
            .update_edge_embeddings(vec![(self.src().node, self.dst().node)], api_key)
            .await
    }
}

#[cfg(test)]
mod plugin_data_tests {
    use super::PluginData;
    use std::sync::Arc;

    #[test]
    fn plugin_data_keeps_one_value_per_type() {
        let data = PluginData::default();
        let first = data.get_or_init(|| 1u32);
        assert!(Arc::ptr_eq(&first, &data.get_or_init(|| 2u32)));
        assert_eq!(*data.clone().get_or_init(|| 3u32), 1);
        assert_eq!(*data.get_or_init(|| "other type"), "other type");
    }
}
