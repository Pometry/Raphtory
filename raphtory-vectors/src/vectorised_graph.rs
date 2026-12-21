use super::{
    entity_db::{EdgeDb, EntityDb, NodeDb},
    utils::apply_window,
    vector_selection::VectorSelection,
};
use crate::{
    cache::CachedEmbeddingModel,
    errors::VectorResult,
    template::DocumentTemplate,
    utils::{doc_hash, find_top_k, DocHashes},
    vector_collection::{lancedb::LanceDbCollection, VectorCollection},
    Embedding, VectorsQuery,
};
use itertools::Itertools;
use raphtory::{
    core::entities::nodes::node_ref::AsNodeRef,
    db::api::view::{DynamicGraph, IntoDynamic, StaticGraphViewOps},
    prelude::GraphViewOps,
};

#[derive(Clone)]
pub struct VectorisedGraph<G: StaticGraphViewOps> {
    pub(crate) source_graph: G,
    pub(crate) template: DocumentTemplate,
    pub(crate) model: CachedEmbeddingModel,
    pub(super) node_db: NodeDb<LanceDbCollection>,
    pub(super) edge_db: EdgeDb<LanceDbCollection>,
    pub(super) node_hashes: DocHashes,
}

impl<G: StaticGraphViewOps> VectorisedGraph<G> {
    /// Deletes this index from disk once nothing uses it any more, unless `live` is the same index.
    pub fn retire(&self, live: &Self) {
        self.node_db.retire(&live.node_db);
        self.edge_db.retire(&live.edge_db);
    }
}

impl<G: StaticGraphViewOps + IntoDynamic> VectorisedGraph<G> {
    pub fn into_dynamic(self) -> VectorisedGraph<DynamicGraph> {
        VectorisedGraph {
            source_graph: self.source_graph.clone().into_dynamic(),
            template: self.template,
            model: self.model,
            node_db: self.node_db,
            edge_db: self.edge_db,
            node_hashes: self.node_hashes,
        }
    }
}

impl<G: StaticGraphViewOps> VectorisedGraph<G> {
    /// Generates and stores embeddings for a batch of nodes
    pub async fn update_nodes<T: AsNodeRef>(&self, nodes: Vec<T>) -> VectorResult<()> {
        let rendered: Vec<_> = nodes
            .iter()
            .filter_map(|node| {
                self.source_graph.node(node).and_then(|node| {
                    let id = node.node.index() as u64;
                    self.template.node(node).map(|doc| (id, doc_hash(&doc), doc))
                })
            })
            .collect();
        let (ids, hashes, docs): (Vec<_>, Vec<_>, Vec<_>) = {
            let saved = self.node_hashes.lock();
            rendered
                .into_iter()
                .filter(|(id, hash, _)| saved.get(id) != Some(hash))
                .multiunzip()
        };
        if ids.is_empty() {
            return Ok(());
        }
        let saved: Vec<_> = ids.iter().copied().zip(hashes).collect();
        let vectors = self.model.get_embeddings(docs).await?;
        self.node_db.insert_vectors(ids, vectors).await?;
        self.node_hashes.lock().extend(saved);
        Ok(())
    }

    /// Generates and stores embeddings for a batch of edges
    pub async fn update_edges<T: AsNodeRef>(&self, edges: Vec<(T, T)>) -> VectorResult<()> {
        let (ids, docs): (Vec<_>, Vec<_>) = edges
            .iter()
            .filter_map(|(src, dst)| {
                self.source_graph.edge(src, dst).and_then(|edge| {
                    let id = edge.edge.pid().0 as u64;
                    self.template.edge(edge).map(|doc| (id, doc))
                })
            })
            .unzip();
        let vectors = self.model.get_embeddings(docs).await?;
        self.edge_db.insert_vectors(ids, vectors).await?;
        Ok(())
    }

    /// Optmize the vector index
    pub async fn optimize_index(&self) -> VectorResult<()> {
        self.node_db.create_or_update_index().await?;
        self.edge_db.create_or_update_index().await?;
        Ok(())
    }

    /// Generates and stores embeddings for a batch of edges
    /// Return an empty selection of documents
    pub fn empty_selection(&self) -> VectorSelection<G> {
        VectorSelection::empty(self.clone())
    }

    /// Search the closest entities to `query` with no more than `limit` entities
    ///
    /// # Arguments
    ///   * query - the embedding to calculate the distance from
    ///   * limit - the maximum number of entities to search
    ///   * window - the window where documents need to belong to in order to be considered
    ///
    /// # Returns
    ///   The vector selection resulting from the search
    pub fn entities_by_similarity(
        &self,
        query: &Embedding,
        limit: usize,
        window: Option<(i64, i64)>,
    ) -> VectorsQuery<VectorResult<VectorSelection<G>>> {
        let view = apply_window(&self.source_graph, window);
        let node_query = self.node_db.top_k(query, limit, view.clone(), None);
        let edge_query = self.edge_db.top_k(query, limit, view, None);
        let cloned = self.clone();
        VectorsQuery::new(Box::pin(async move {
            let nodes = node_query.execute().await?;
            let edges = edge_query.execute().await?;
            let docs = find_top_k(nodes.into_iter().chain(edges), limit).collect::<Vec<_>>();
            Ok(VectorSelection::new(cloned, docs))
        }))
    }

    /// Search the closest nodes to `query` with no more than `limit` nodes
    ///
    /// # Arguments
    ///   * query - the embedding to calculate the distance from
    ///   * limit - the maximum number of nodes to search
    ///   * window - the window where documents need to belong to in order to be considered
    ///
    /// # Returns
    ///   The vector selection resulting from the search
    pub fn nodes_by_similarity(
        &self,
        query: &Embedding,
        limit: usize,
        window: Option<(i64, i64)>,
    ) -> VectorsQuery<VectorResult<VectorSelection<G>>> {
        let view = apply_window(&self.source_graph, window);
        let query = self.node_db.top_k(query, limit, view, None);
        let cloned = self.clone();
        VectorsQuery::new(Box::pin(async move {
            let docs = query.execute().await?;
            Ok(VectorSelection::new(cloned, docs))
        }))
    }

    /// Search the closest edges to `query` with no more than `limit` edges
    ///
    /// # Arguments
    ///   * query - the embedding to calculate the distance from
    ///   * limit - the maximum number of edges to search
    ///   * window - the window where documents need to belong to in order to be considered
    ///
    /// # Returns
    ///   The vector selection resulting from the search
    pub fn edges_by_similarity(
        &self,
        query: &Embedding,
        limit: usize,
        window: Option<(i64, i64)>,
    ) -> VectorsQuery<VectorResult<VectorSelection<G>>> {
        let view = apply_window(&self.source_graph, window);
        let query = self.edge_db.top_k(query, limit, view, None);
        let cloned = self.clone();
        VectorsQuery::new(Box::pin(async move {
            let docs = query.execute().await?;
            Ok(VectorSelection::new(cloned, docs))
        }))
    }

    /// Returns the embedding for the given text using the embedding model setup for this graph
    pub async fn embed_text<T: Into<String>>(&self, text: T) -> VectorResult<Embedding> {
        self.model.get_single(text.into()).await
    }

    pub fn model(&self) -> &CachedEmbeddingModel {
        &self.model
    }

    /// This graph, embedding queries and updated entities with `api_key` instead of the model's
    /// configured key.
    pub fn with_api_key(&self, api_key: Option<String>) -> Self {
        Self {
            model: self.model.with_api_key(api_key),
            ..self.clone()
        }
    }
}
