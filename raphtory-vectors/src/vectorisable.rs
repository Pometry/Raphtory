use super::{
    entity_db::{EdgeDb, NodeDb},
    storage::{collection_names, db_path, meta_path, VectorMeta},
};
use crate::{
    cache::CachedEmbeddingModel,
    embeddings::compute_embeddings,
    entity_db::EntityDb,
    entity_ref::EntityRef,
    errors::{VectorError, VectorResult},
    template::DocumentTemplate,
    vector_collection::{
        lancedb::LanceDb, CollectionPath, LanceDbCollection, VectorCollection,
        VectorCollectionFactory,
    },
    vectorised_graph::VectorisedGraph,
};
use async_trait::async_trait;
use raphtory::{
    db::api::view::{internal::IntoDynamic, StaticGraphViewOps},
    prelude::{EdgeViewOps, GraphViewOps, NodeViewOps},
};
use roaring::RoaringTreemap;
use std::{path::Path, sync::Arc};
use tracing::info;

#[async_trait]
pub trait Vectorisable<G: StaticGraphViewOps> {
    /// Embed every document in the graph, replacing whatever was indexed before.
    ///
    /// Required after a change of template or embedding model, since every stored vector is then
    /// stale. The new documents are written to a fresh generation of collections and the index only
    /// switches to it once everything is in place, so the previous index keeps serving until then
    /// and a rebuild that never finishes leaves it untouched.
    ///
    /// # Arguments:
    ///   * model - the embedding function to translate documents to embeddings
    ///   * template - the template to use to translate entities into documents
    ///   * path - where to persist the index, or None for a temporary one
    ///   * verbose - whether or not to print logs reporting the progress
    async fn vectorise(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: Option<&Path>,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>>;

    /// Embed only the entities that are not in the index yet, leaving indexed rows untouched.
    ///
    /// Costs one scan of the stored ids plus the documents that are actually missing, so it is cheap
    /// enough to run routinely, and it is never destructive. Errors if there is no index yet, or if
    /// the stored template or model differs from the one given — the result would otherwise mix
    /// vectors from two different models.
    async fn vectorise_missing(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: &Path,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>>;
}

#[async_trait]
impl<G: StaticGraphViewOps + IntoDynamic + Send> Vectorisable<G> for G {
    async fn vectorise(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: Option<&Path>,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>> {
        let factory = LanceDb;
        let dim = model.dim().ok_or_else(|| VectorError::UnresolvedModel)?;
        let db_path: CollectionPath = match path {
            Some(path) => Arc::new(db_path(path)),
            None => Arc::new(tempfile::tempdir()?),
        };

        // a generation of its own, so the one in use is untouched until the meta switch at the end
        let generation = match path {
            Some(path) => match VectorMeta::read_from_path(&meta_path(path)).await {
                Ok(meta) => meta.generation + 1,
                Err(_) => 0,
            },
            None => 0,
        };
        let (node_table, edge_table) = collection_names(generation);
        let node_db = NodeDb(
            factory
                .new_collection(db_path.clone(), &node_table, dim)
                .await?,
        );
        let edge_db = EdgeDb(factory.new_collection(db_path, &edge_table, dim).await?);

        self.index_entities(
            model,
            template,
            path,
            generation,
            node_db,
            edge_db,
            &RoaringTreemap::new(),
            &RoaringTreemap::new(),
            verbose,
        )
        .await
    }

    async fn vectorise_missing(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: &Path,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>> {
        let factory = LanceDb;
        let dim = model.dim().ok_or_else(|| VectorError::UnresolvedModel)?;
        let meta = VectorMeta::read_from_path(&meta_path(path)).await?;
        if meta.template != template || meta.model != model.model {
            return Err(VectorError::VectorTemplateChanged);
        }

        let db_path: CollectionPath = Arc::new(db_path(path));
        let (node_table, edge_table) = collection_names(meta.generation);
        let node_db = NodeDb(factory.from_path(db_path.clone(), &node_table, dim).await?);
        let edge_db = EdgeDb(factory.from_path(db_path, &edge_table, dim).await?);
        let indexed_nodes = node_db.existing_ids().await?;
        let indexed_edges = edge_db.existing_ids().await?;

        self.index_entities(
            model,
            template,
            Some(path),
            meta.generation,
            node_db,
            edge_db,
            &indexed_nodes,
            &indexed_edges,
            verbose,
        )
        .await
    }
}

/// Build a private index for a new version. The new graph may change any
/// property used by a document, including an endpoint of an existing edge.
/// Reuse a stored embedding only for the same model and the same rendered text.
pub async fn vectorise_stage<G: StaticGraphViewOps + IntoDynamic + Send>(
    graph: &G,
    previous: Option<&VectorisedGraph<G>>,
    model: CachedEmbeddingModel,
    template: DocumentTemplate,
    path: &Path,
) -> VectorResult<()> {
    let index = match previous.filter(|old| old.model.model == model.model) {
        Some(old) => reuse_embeddings(graph, old, model, template, path).await?,
        None => graph.vectorise(model, template, Some(path), false).await?,
    };
    // The standalone renderer logs and skips individual render failures.
    // A stage must have every enabled document before it can be published.
    if index.template.node_template.is_some() {
        index.node_db.check_count(graph.count_nodes()).await?;
    }
    if index.template.edge_template.is_some() {
        index.edge_db.check_count(graph.count_edges()).await?;
    }
    Ok(())
}

async fn reuse_embeddings<G: StaticGraphViewOps + IntoDynamic + Send>(
    graph: &G,
    old: &VectorisedGraph<G>,
    model: CachedEmbeddingModel,
    template: DocumentTemplate,
    path: &Path,
) -> VectorResult<VectorisedGraph<G>> {
    let dim = model.dim().ok_or(VectorError::UnresolvedModel)?;
    let db: CollectionPath = Arc::new(db_path(path));
    let (nodes, edges) = collection_names(0);
    let nodes = NodeDb(LanceDb.new_collection(db.clone(), &nodes, dim).await?);
    let edges = EdgeDb(LanceDb.new_collection(db, &edges, dim).await?);
    let reused_nodes = nodes
        .reuse_from(&old.node_db, |id| {
            let prior = EntityRef::Node(id).as_node_view(&old.source_graph)?;
            let next = graph.node(prior.id())?;
            let dest = next.node.0 as u64;
            (old.template.node(prior)? == template.node(next)?).then_some(dest)
        })
        .await?;
    let reused_edges = edges
        .reuse_from(&old.edge_db, |id| {
            let prior = EntityRef::Edge(id).as_edge_view(&old.source_graph)?;
            let next = graph.edge(prior.src().id(), prior.dst().id())?;
            let dest = next.edge.pid().0 as u64;
            (old.template.edge(prior)? == template.edge(next)?).then_some(dest)
        })
        .await?;
    graph
        .index_entities(
            model,
            template,
            Some(path),
            0,
            nodes,
            edges,
            &reused_nodes,
            &reused_edges,
            false,
        )
        .await
}

/// Shared body of the vectorise operations: embed every entity that is not skipped into the
/// given collections, then publish the generation by writing the meta.
trait IndexEntities<G: StaticGraphViewOps> {
    #[allow(clippy::too_many_arguments)]
    async fn index_entities(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: Option<&Path>,
        generation: u64,
        node_db: NodeDb<LanceDbCollection>,
        edge_db: EdgeDb<LanceDbCollection>,
        skip_nodes: &RoaringTreemap,
        skip_edges: &RoaringTreemap,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>>;
}

impl<G: StaticGraphViewOps + IntoDynamic + Send> IndexEntities<G> for G {
    async fn index_entities(
        &self,
        model: CachedEmbeddingModel,
        template: DocumentTemplate,
        path: Option<&Path>,
        generation: u64,
        node_db: NodeDb<LanceDbCollection>,
        edge_db: EdgeDb<LanceDbCollection>,
        skip_nodes: &RoaringTreemap,
        skip_edges: &RoaringTreemap,
        verbose: bool,
    ) -> VectorResult<VectorisedGraph<G>> {
        if verbose {
            info!("computing embeddings for nodes");
        }
        // skipping happens before the template is rendered, so a call with nothing to do costs one
        // scan of the stored ids and no document building
        let nodes = self.nodes();
        let node_docs = nodes
            .iter()
            .map(|node| (node.node.0 as u64, node))
            .filter(|(id, _)| !skip_nodes.contains(*id))
            .filter_map(|(id, node)| template.node(node).map(|doc| (id, doc)));
        node_db
            .insert_vector_stream(compute_embeddings(node_docs, &model))
            .await?;
        node_db.create_or_update_index().await?;

        if verbose {
            info!("computing embeddings for edges");
        }
        let edges = self.edges();
        let edge_docs = edges
            .iter()
            .map(|edge| (edge.edge.pid().0 as u64, edge))
            .filter(|(id, _)| !skip_edges.contains(*id))
            .filter_map(|(id, edge)| template.edge(edge).map(|doc| (id, doc)));
        edge_db
            .insert_vector_stream(compute_embeddings(edge_docs, &model))
            .await?;
        edge_db.create_or_update_index().await?;

        // last: until this lands, readers and reloads still use the previous generation
        if let Some(path) = path {
            let meta = VectorMeta {
                template: template.clone(),
                model: model.model.clone(),
                generation,
            };
            meta.write_to_path(path)?;
        }

        Ok(VectorisedGraph {
            source_graph: self.clone(),
            template,
            model,
            node_db,
            edge_db,
        })
    }
}
