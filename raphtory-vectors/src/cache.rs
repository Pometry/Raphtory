use crate::{
    embeddings::{EmbeddingError, ModelConfig},
    errors::VectorResult,
    Embedding,
};
use futures_util::StreamExt;
use heed::{types::SerdeBincode, CommitOrAbort, Database, Env, EnvOpenOptions};
use moka::future::Cache;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    hash::Hasher,
    ops::Deref,
    path::Path,
    sync::Arc,
};
use twox_hash::XxHash3_64;

pub const CONTENT_SAMPLE: &str = "raphtory"; // DON'T CHANGE THIS STRING BY ANY MEANS

const MAX_DISK_ITEMS: usize = 1_000_000;
const MAX_VECTOR_DIM: usize = 8960;
const MAX_TEXT_LENGTH: usize = 200_000;

#[derive(Debug, Serialize, Deserialize, Clone)]
struct CacheEntry {
    model: ModelConfig,
    text: String,
    vector: Embedding,
}
type VectorDb = Database<'static, SerdeBincode<u64>, SerdeBincode<CacheEntry>>;

enum VectorStore {
    Mem(RwLock<HashMap<u64, CacheEntry>>),
    Disk { env: Env, db: VectorDb },
}

impl VectorStore {
    fn in_memory() -> Self {
        Self::Mem(Default::default())
    }

    fn on_disk(path: &Path) -> VectorResult<Self> {
        let _ = std::fs::create_dir_all(path);
        let page_size = 16384;
        let max_size =
            (MAX_DISK_ITEMS * (MAX_VECTOR_DIM * 4 + MAX_TEXT_LENGTH)) / page_size * page_size;

        let env = unsafe { EnvOpenOptions::new().map_size(max_size).open(path) }?;

        let rtxn = env.read_txn()?;
        let db = match env
            .open_databases_and_commit(rtxn, |dbo, rtxn| {
                let local_database = dbo.open_database(rtxn, None)?;
                Ok::<_, heed::Error>(CommitOrAbort::<_, ()>::Commit(local_database))
            })?
            .unwrap_commit()
        {
            Some(db) => db,
            None => {
                let wtxn = env.write_txn()?;
                let db = env
                    .create_databases_and_commit(wtxn, |wdo, wtxn| {
                        let db = wdo.create_database(wtxn, None)?;
                        Ok::<_, heed::Error>(CommitOrAbort::<_, ()>::Commit(db))
                    })?
                    .unwrap_commit();
                db
            }
        };
        Ok(Self::Disk { env, db })
    }

    fn get_disk_keys(&self) -> VectorResult<Vec<u64>> {
        match self {
            VectorStore::Mem(_) => Ok(vec![]),
            VectorStore::Disk { env, db } => {
                let rtxn = env.read_txn()?;
                let iter = db.iter(&rtxn)?;
                let result: Result<Vec<u64>, heed::Error> =
                    iter.map(|result| result.map(|(id, _)| id)).collect();
                Ok(result?) // TODO: simplify this?, use into inside of the map?
            }
        }
    }

    fn get(&self, key: &u64) -> Option<CacheEntry> {
        match self {
            VectorStore::Mem(store) => store.read_recursive().get(key).cloned(),
            VectorStore::Disk { env, db } => {
                let rtxn = env.read_txn().ok()?;
                db.get(&rtxn, key).ok()?
            }
        }
    }

    fn insert(&self, key: u64, value: CacheEntry) {
        match self {
            VectorStore::Mem(store) => {
                store.write().insert(key, value);
            }
            VectorStore::Disk { env, db } => {
                if let Ok(mut wtxn) = env.write_txn() {
                    let _ = db.put(&mut wtxn, &key, &value);
                    let _ = wtxn.commit();
                }
            }
        }
    }

    fn remove(&self, key: &u64) {
        match self {
            VectorStore::Mem(store) => {
                store.write().remove(key);
            }
            VectorStore::Disk { env, db } => {
                // this is a bit dangerous, because if delete ops fail and insert ops succeed,
                // the cache might explode in size, but that is very unlikely to happen
                if let Ok(mut wtxn) = env.write_txn() {
                    let _ = db.delete(&mut wtxn, key);
                    let _ = wtxn.commit();
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct VectorCache {
    store: Arc<VectorStore>,
    cache: Arc<Cache<u64, ()>>,
    models: Arc<Cache<ModelConfig, ModelConfig>>, // this always lives only in memory, precisely to force resampling from different environments
}

impl VectorCache {
    pub fn in_memory() -> Self {
        Self {
            store: VectorStore::in_memory().into(),
            cache: Cache::new(10).into(),
            models: build_model_cache(),
        }
    }

    pub async fn on_disk(path: &Path) -> VectorResult<Self> {
        let store: Arc<_> = VectorStore::on_disk(path)?.into();
        let cloned = store.clone();

        let cache: Arc<Cache<u64, ()>> = Cache::builder()
            .max_capacity(MAX_DISK_ITEMS as u64)
            .eviction_listener(move |key: Arc<u64>, _value: (), _cause| cloned.remove(key.as_ref()))
            .build()
            .into();

        for key in store.get_disk_keys()? {
            cache.insert(key, ()).await;
        }

        Ok(Self {
            store,
            cache,
            models: build_model_cache(),
        })
    }

    /// `api_key` is the caller's own key for the embedding API, used for every call the returned
    /// model makes; without one the model's configured key is used.
    pub async fn openai(
        &self,
        config: ModelConfig,
        api_key: Option<String>,
    ) -> VectorResult<CachedEmbeddingModel> {
        self.validate_and_set_dim(config, api_key).await
    }

    pub(super) async fn validate_and_set_dim(
        &self,
        model: ModelConfig,
        api_key: Option<String>,
    ) -> VectorResult<CachedEmbeddingModel> {
        let expected_model = self
            .load_model_dim(model.clone(), api_key.as_deref())
            .await?;
        Ok(CachedEmbeddingModel {
            model: expected_model,
            cache: self.clone(),
            api_key,
        })
    }

    async fn load_model_dim(
        &self,
        config: ModelConfig,
        api_key: Option<&str>,
    ) -> VectorResult<ModelConfig> {
        let cloned_config = config.clone();
        let model = self
            .models
            .try_get_with(config, async {
                let mut vectors = cloned_config
                    .call(vec![CONTENT_SAMPLE.to_owned()], api_key)
                    .await?;
                let sample = vectors.remove(0);
                Ok(cloned_config.with_dimension(sample.len()))
            })
            .await
            .map_err(|error: Arc<EmbeddingError>| {
                let inner: &EmbeddingError = error.deref();
                inner.clone()
            })?;
        Ok(model)
    }

    pub async fn get(&self, model: &ModelConfig, text: &str) -> Option<Embedding> {
        let hash = hash(model, text);
        self.cache.get(&hash).await?;
        let entry = self.store.get(&hash)?;
        if &entry.model == model && entry.text == text {
            Some(entry.vector)
        } else {
            None
        }
    }

    pub async fn insert(&self, model: ModelConfig, text: String, vector: Embedding) {
        let hash = hash(&model, &text);
        let entry = CacheEntry {
            model,
            text,
            vector,
        };
        self.store.insert(hash, entry);
        self.cache.insert(hash, ()).await;
    }
}

fn build_model_cache() -> Arc<Cache<ModelConfig, ModelConfig>> {
    Cache::new(u64::MAX).into()
}

#[derive(Clone)]
pub struct CachedEmbeddingModel {
    cache: VectorCache,
    pub(super) model: ModelConfig,
    api_key: Option<String>,
}

impl CachedEmbeddingModel {
    pub fn new(cache: VectorCache, model: ModelConfig) -> Self {
        Self {
            cache,
            model,
            api_key: None,
        }
    }

    /// This model, making its embedding calls with `api_key` instead of its configured key.
    pub fn with_api_key(&self, api_key: Option<String>) -> Self {
        Self {
            api_key,
            ..self.clone()
        }
    }

    pub fn dim(&self) -> Option<usize> {
        self.model.dim()
    }

    pub async fn get_embeddings(
        &self,
        texts: Vec<String>,
    ) -> VectorResult<impl Iterator<Item = Embedding> + '_> {
        // TODO: review, turned this into a vec only to make compute_embeddings work
        let results: Vec<_> = futures_util::stream::iter(texts)
            .then(|text| async move {
                match self.cache.get(&self.model, &text).await {
                    Some(cached) => (text, Some(cached)),
                    None => (text, None),
                }
            })
            .collect()
            .await;
        let misses: Vec<_> = results
            .iter()
            .filter_map(|(text, vector)| match vector {
                Some(_) => None,
                None => Some(text.clone()),
            })
            .collect();
        let mut fresh_vectors: VecDeque<_> = if !misses.is_empty() {
            self.model
                .call(misses.clone(), self.api_key.as_deref())
                .await?
                .into()
        } else {
            vec![].into()
        };
        // The initial sample discovers the dimension. All later replies must
        // match it before any of the batch can enter the cache.
        if let Some(dim) = self.dim() {
            if fresh_vectors.iter().any(|v| v.len() != dim) {
                return Err(std::io::Error::other("Embedding dimension mismatch").into());
            }
        }
        futures_util::stream::iter(misses.into_iter().zip(fresh_vectors.iter().cloned()))
            .for_each(|(text, vector)| self.cache.insert(self.model.clone(), text, vector))
            .await;
        let embeddings = results.into_iter().map(move |(_, vector)| match vector {
            Some(vector) => vector,
            None => fresh_vectors.pop_front().unwrap(),
        });
        Ok(embeddings)
    }

    pub(super) async fn get_single(&self, text: String) -> VectorResult<Embedding> {
        let mut embeddings = self.get_embeddings(vec![text]).await?;
        Ok(embeddings.next().unwrap())
    }
}

const HASH_SEED: u64 = 0x7261_7068_746f_7279; // "raphtory"

pub fn hash(model: &ModelConfig, text: &str) -> u64 {
    let mut state = XxHash3_64::with_seed(HASH_SEED);
    match model {
        ModelConfig::OpenAI(config) => {
            write_bytes(&mut state, b"openai");
            write_bytes(&mut state, config.model.as_bytes());
            write_opt_bytes(&mut state, config.api_base.as_deref().map(str::as_bytes));
            write_opt_bytes(&mut state, config.api_key_env.as_deref().map(str::as_bytes));
            write_opt_bytes(&mut state, config.org_id.as_deref().map(str::as_bytes));
            write_opt_bytes(&mut state, config.project_id.as_deref().map(str::as_bytes));
            match config.dim {
                None => state.write(&[0]),
                Some(dim) => {
                    state.write(&[1]);
                    state.write(&(dim as u64).to_le_bytes());
                }
            }
        }
    }
    write_bytes(&mut state, text.as_bytes());
    state.finish()
}

fn write_bytes(state: &mut XxHash3_64, bytes: &[u8]) {
    state.write(&(bytes.len() as u64).to_le_bytes());
    state.write(bytes);
}

fn write_opt_bytes(state: &mut XxHash3_64, bytes: Option<&[u8]>) {
    match bytes {
        None => state.write(&[0]),
        Some(bytes) => {
            state.write(&[1]);
            write_bytes(state, bytes);
        }
    }
}
