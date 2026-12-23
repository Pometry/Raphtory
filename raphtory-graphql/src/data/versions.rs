//! Version activation and recovery. Keep the cache key locked through
//! pointer publication, and drain readers before taking the directory write lock.

#[cfg(test)]
use super::{pause, Gap};
use super::{Data, InsertionError};
use crate::{
    graph::GraphWithVectors,
    paths::{ExistingGraphFolder, ValidGraphPaths},
    permissions::require_graph_write,
    rayon::blocking_io,
    GQLError,
};
use async_graphql::Context;
use raphtory::{db::api::view::MaterializedGraph, errors::GraphError};
use raphtory_api::core::storage::graph_folder::{GraphFolder, GraphPaths};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{future::Future, path::Path, sync::Arc};

impl Data {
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
        prepare: impl Future<Output = Result<Option<MaterializedGraph>, GQLError>>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        self.replace_graph_unchecked(path, prepare, commit).await
    }

    /// [`Self::replace_graph`] without the caller's permission check.
    pub(crate) async fn replace_graph_unchecked(
        &self,
        path: &str,
        prepare: impl Future<Output = Result<Option<MaterializedGraph>, GQLError>>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError> + Send + 'static,
    ) -> Result<(), GQLError> {
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, path)?;
        if self.is_read_only(path) {
            if let Some(graph) = prepare.await? {
                // The writer's drop flushes: keep it off async workers.
                blocking_io(move || drop(graph)).await;
            }
            return self.activate_read_only(folder, None, commit).await;
        }

        let mut entry = self.inner.cache.take_active(path).await;
        #[cfg(test)]
        pause::at(Gap::ReplacePreparing).await;
        let new_graph = prepare.await?;
        self.flush_graph(&mut entry).await;
        let insertion = |err| InsertionError::from_graph_err(path, err);
        let active = self
            .commit_activation(path, || {
                commit(folder.root())?;
                Ok(folder.root().active_version()?)
            })
            .map_err(insertion)?;
        let folder = folder.with_version(active).map_err(insertion)?;
        let graph = match new_graph {
            Some(graph) => {
                let graph = GraphWithVectors::new(graph, None, folder);
                graph.set_dirty(false);
                graph
            }
            None => self.read_graph_from_disk(folder).await.map_err(insertion)?,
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
        let opened = self.read_graph_from_disk(folder.clone()).await?;
        self.activate_read_only(folder, Some(opened), commit).await
    }

    /// A named version is opened before activation. For a stage, only the commit
    /// determines the version, so open it afterwards under the same cache guard.
    async fn activate_read_only(
        &self,
        folder: ExistingGraphFolder,
        mut opened: Option<GraphWithVectors>,
        commit: impl FnOnce(&Path) -> Result<(), GraphError>,
    ) -> Result<(), GQLError> {
        let path = folder.local_path().to_owned();
        let mut entry = self.inner.cache.take_active(&path).await;
        // Switching a graph back to read-only may leave an earlier writer in
        // the cache. Persist it before serving a view of the same files.
        if let Some(old) = entry.graph().filter(|g| !g.core_graph().is_immutable()) {
            let reopen = opened.take().is_some();
            let writer = old.clone();
            blocking_io(move || writer.persist_cached()).await?;
            if reopen {
                opened = Some(self.read_graph_from_disk(folder.clone()).await?);
            }
        }
        self.inner.cache.retire(entry.graph());
        entry.clear();
        self.commit_activation(&path, || commit(folder.root()))?;
        let graph = match opened {
            Some(graph) => graph,
            None => self.read_active_from_disk(folder).await?,
        };
        Ok(entry.insert(&path, graph)?)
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
        let mut target = active.unwrap_or(folder.version());
        let root = folder.root().to_owned();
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
            let removing = |v| v != target && doomed.contains(&v);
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
            target = active.unwrap_or(pointer);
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
                let resolved = folder.resolve_replaced(kept, target, |_| selected)?;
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
}
