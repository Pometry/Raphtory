use super::{
    cache::{CachedEmbeddingModel, VectorCache},
    entity_db::{EdgeDb, NodeDb},
    template::DocumentTemplate,
    vectorised_graph::VectorisedGraph,
};
use crate::{
    embeddings::ModelConfig,
    errors::{VectorError, VectorResult},
    vector_collection::{lancedb::LanceDb, VectorCollectionFactory},
};
use async_openai::config::{OpenAIConfig, OPENAI_API_BASE};
use raphtory::db::api::view::StaticGraphViewOps;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::NamedTempFile;
use tokio::sync::OnceCell;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct OpenAIEmbeddings {
    pub model: String,
    pub api_base: Option<String>,
    pub api_key_env: Option<String>,
    pub org_id: Option<String>,
    pub project_id: Option<String>,
    pub dim: Option<usize>,
}

impl OpenAIEmbeddings {
    pub fn empty(name: impl AsRef<str>) -> Self {
        Self {
            model: name.as_ref().to_owned(),
            api_base: None,
            api_key_env: None,
            org_id: None,
            project_id: None,
            dim: None,
        }
    }

    pub fn new(model: impl AsRef<str>, api_base: impl AsRef<str>) -> Self {
        Self {
            model: model.as_ref().to_owned(),
            api_base: Some(api_base.as_ref().to_owned()),
            api_key_env: None,
            org_id: None,
            project_id: None,
            dim: None,
        }
    }

    /// `api_key` is the caller's own key; without one the key is read from `api_key_env`.
    pub(super) fn resolve_config(&self, api_key: Option<&str>) -> OpenAIConfig {
        let api_key_env = self
            .api_key_env
            .clone()
            .unwrap_or("OPENAI_API_KEY".to_owned());
        let api_key = match api_key {
            Some(key) => key.to_owned(),
            None => std::env::var(api_key_env).unwrap_or_default(), // TODO: raise error if api_key_env provided but not var defined
        };

        let api_base = self.api_base.clone().unwrap_or(OPENAI_API_BASE.to_owned());

        OpenAIConfig::new()
            .with_api_base(api_base)
            .with_api_key(api_key)
            .with_org_id(self.org_id.clone().unwrap_or_default())
            .with_project_id(self.project_id.clone().unwrap_or_default())
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub(super) struct VectorMeta {
    pub(super) template: DocumentTemplate,
    pub(super) model: ModelConfig,
    /// Which generation of the collections this meta points at. A full rebuild writes a new
    /// generation and only then updates this file, so the switch is a single atomic write and a
    /// rebuild that never finishes leaves the previous generation in use. Absent in metas written
    /// before generations existed, which are generation 0.
    #[serde(default)]
    pub(super) generation: u64,
}

/// Collection names for a generation. Generation 0 keeps the original names so stores written
/// before generations existed are read without migration.
pub(super) fn collection_names(generation: u64) -> (String, String) {
    if generation == 0 {
        ("nodes".to_owned(), "edges".to_owned())
    } else {
        (format!("nodes_{generation}"), format!("edges_{generation}"))
    }
}

/// Inverse of [`collection_names`].
fn generation_of(table: &str) -> Option<u64> {
    let suffix = table
        .strip_prefix("nodes")
        .or_else(|| table.strip_prefix("edges"))?;
    match suffix.strip_prefix('_') {
        Some(generation) => generation.parse().ok(),
        None => suffix.is_empty().then_some(0),
    }
}

/// Deletes the collections of generations older than `live`. Readers of them will fail.
async fn drop_retired_generations(path: &Path, live: u64) -> VectorResult<()> {
    LanceDb::drop_tables(&db_path(path), |table| {
        generation_of(table).is_some_and(|generation| generation < live)
    })
    .await
}

impl VectorMeta {
    /// Atomically writes the new meta file
    pub(super) fn write_to_path(&self, path: &Path) -> Result<(), VectorError> {
        let mut file = NamedTempFile::new_in(path)?;
        serde_json::to_writer(&mut file, self)?;
        file.as_file().sync_all()?;
        file.persist(meta_path(path))?;
        Ok(())
    }

    pub(super) async fn read_from_path(path: &Path) -> VectorResult<Self> {
        let meta_string = std::fs::read_to_string(path)?;
        let meta: VectorMeta = serde_json::from_str(&meta_string)?;
        Ok(meta)
    }
}

#[derive(Clone)]
pub struct LazyDiskVectorCache {
    path: PathBuf,
    // shared by every clone: the on-disk cache is a heed env, and heed refuses to open the same
    // path twice in one process, so each clone resolving its own cell would fail
    cache: Arc<OnceCell<VectorCache>>,
}

impl LazyDiskVectorCache {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            cache: Default::default(),
        }
    }

    pub async fn resolve(&self) -> VectorResult<&VectorCache> {
        self.cache
            .get_or_try_init(async || VectorCache::on_disk(&self.path.clone()).await)
            .await
    }
}

// This is currently being used only by the GraphQL server,if that changes, accepting LazyDiskVectorCache might be too inflexible
impl<G: StaticGraphViewOps> VectorisedGraph<G> {
    pub async fn read_from_path(
        path: &Path,
        graph: G,
        cache: &LazyDiskVectorCache,
    ) -> VectorResult<Self> {
        let meta = VectorMeta::read_from_path(&meta_path(path)).await?;
        // generations leaked by a crash or by versions that never deleted them
        drop_retired_generations(path, meta.generation).await?;
        Self::open(path, graph, cache, meta).await
    }

    /// A published snapshot is immutable. Do not sweep other generations or
    /// contact an embedding provider while opening it on a replica.
    pub async fn read_snapshot(
        path: &Path,
        graph: G,
        cache: &LazyDiskVectorCache,
    ) -> VectorResult<Self> {
        let meta = VectorMeta::read_from_path(&meta_path(path)).await?;
        if meta.model.dim().is_none_or(|d| d == 0) {
            return Err(VectorError::UnresolvedModel);
        }
        meta.template.validate()?;
        if !db_path(path).is_dir() {
            return Err(VectorError::VectorDbDoesntExist(path.display().to_string()));
        }
        let index = Self::open(path, graph, cache, meta).await?;
        index.node_db.validate_schema().await?;
        index.edge_db.validate_schema().await?;
        Ok(index)
    }

    async fn open(
        path: &Path,
        graph: G,
        cache: &LazyDiskVectorCache,
        meta: VectorMeta,
    ) -> VectorResult<Self> {
        let factory = LanceDb;
        let db_path = Arc::new(db_path(path));
        // TODO: put table names in common place? maybe some trait function for EntityDb that returns it

        let resolved = cache.resolve().await?;
        // the index records its dimension, so loading it needs no call to the embedding API
        let model = match meta.model.dim() {
            Some(_) => CachedEmbeddingModel::new(resolved.clone(), meta.model),
            None => resolved.validate_and_set_dim(meta.model, None).await?,
        };
        let dim = model.dim().ok_or_else(|| VectorError::UnresolvedModel)?;

        let (node_table, edge_table) = collection_names(meta.generation);
        let node_db = NodeDb(factory.from_path(db_path.clone(), &node_table, dim).await?);
        let edge_db = EdgeDb(factory.from_path(db_path, &edge_table, dim).await?);

        Ok(VectorisedGraph {
            template: meta.template,
            source_graph: graph,
            model,
            node_db,
            edge_db,
        })
    }
}

pub(super) fn meta_path(path: &Path) -> PathBuf {
    path.join("meta")
}

pub(super) fn db_path(path: &Path) -> PathBuf {
    path.join("db")
}
