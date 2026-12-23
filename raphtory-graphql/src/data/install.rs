//! Graph creation, upload and copy share a single grant and rollback boundary.
#![allow(clippy::result_large_err)]

use super::{Data, InsertionError};
use crate::{
    graph::GraphWithVectors,
    paths::{ExistingGraphFolder, PathValidationError, ValidGraphPaths, ValidWriteableGraphFolder},
    rayon::{blocking_compute, blocking_io},
    GQLError,
};
use raphtory::{
    db::api::{
        storage::storage::{Extension, PersistenceStrategy},
        view::{internal::InternalStorageOps, GraphViewOps, MaterializedGraph, StaticGraphViewOps},
    },
    errors::GraphError,
    prelude::AdditionOps,
};
use raphtory_api::core::storage::graph_folder::{DataFolder, GraphPaths};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{
    io::{Read, Seek},
    path::Path,
};

type WriteFiles =
    Box<dyn FnOnce(&ValidWriteableGraphFolder) -> Result<(), PathValidationError> + Send>;

pub(crate) enum GraphInput {
    Graph(MaterializedGraph),
    Files { recover: bool, write: WriteFiles },
}

impl GraphInput {
    pub(super) fn files(
        recover: bool,
        write: impl FnOnce(&ValidWriteableGraphFolder) -> Result<(), PathValidationError>
            + Send
            + 'static,
    ) -> Self {
        Self::Files {
            recover,
            write: Box::new(write),
        }
    }

    async fn install(
        self,
        data: &Data,
        folder: ValidWriteableGraphFolder,
    ) -> Result<GraphWithVectors, InsertionError> {
        let path = folder.local_path().to_owned();
        let graph_error = |err| InsertionError::from_graph_err(&path, err);
        let (graph, existing) = match self {
            Self::Graph(graph) => {
                let args = data.inner.graph_args.clone();
                blocking_compute(move || {
                    let (dirty, graph) = folder.write_graph_data(graph, args)?;
                    let existing = folder.finish()?.as_existing()?;
                    let graph = GraphWithVectors::new(graph, None, existing.clone());
                    graph.set_dirty(dirty);
                    Ok::<_, InsertionError>((graph, existing))
                })
                .await??
            }
            Self::Files { recover, write } => {
                let existing = blocking_io(move || {
                    write(&folder)?;
                    folder.finish()?.as_existing()
                })
                .await?;
                if !recover {
                    return data
                        .read_graph_from_disk(existing)
                        .await
                        .map_err(graph_error);
                }
                // An upload can originate from a live writer. Open it writable
                // once so its drop can finish recovery before a read-only open.
                let graph = data
                    .open_folder(existing.clone(), false)
                    .await
                    .map_err(graph_error)?;
                (graph, existing)
            }
        };
        data.serve_written(graph, existing)
            .await
            .map_err(graph_error)
    }
}

impl Data {
    pub(crate) async fn folder_for_insert(
        &self,
        path: &str,
        overwrite: bool,
    ) -> Result<ValidWriteableGraphFolder, GQLError> {
        let guard = if overwrite {
            self.write_work_dir_replacing(path).await?
        } else {
            self.work_dir().write().await
        };
        Ok(guard.validate_path_for_insert(path, overwrite)?)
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
            GraphInput::files(recover, move |folder| folder.move_graph_from(&scratch))
        } else {
            GraphInput::Graph(blocking_compute(move || view.materialize()).await??)
        };
        let folder = self.folder_for_insert(path, overwrite).await?;
        self.insert_granted(folder, copy, grant).await
    }

    pub async fn insert_graph(
        &self,
        folder: ValidWriteableGraphFolder,
        graph: MaterializedGraph,
    ) -> Result<(), InsertionError> {
        self.insert_granted(folder, GraphInput::Graph(graph), || Ok(()))
            .await
    }

    pub async fn insert_graph_as_bytes<R: Read + Seek + Send + 'static>(
        &self,
        folder: ValidWriteableGraphFolder,
        bytes: R,
    ) -> Result<(), InsertionError> {
        self.insert_granted(folder, self.upload(bytes), || Ok(()))
            .await
    }

    pub(crate) fn upload(&self, bytes: impl Read + Seek + Send + 'static) -> GraphInput {
        let args = self.inner.graph_args.clone();
        GraphInput::files(true, move |folder| folder.write_graph_bytes(bytes, args))
    }

    /// Keep rollback with the installer if the request is cancelled. Only the
    /// original request can grant access, after reopen and before cache publication.
    pub(crate) async fn insert_granted<E: From<InsertionError>>(
        &self,
        mut folder: ValidWriteableGraphFolder,
        input: GraphInput,
        grant: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let key = folder.local_path().to_owned();
        let mut entry = self.inner.cache.take_active(&key).await;
        self.flush_graph(&mut entry).await;
        let pending = folder.pending_grant().map_err(InsertionError::from)?;
        let data = self.clone();
        let (prepared, pending) =
            tokio::spawn(async move { (input.install(&data, folder).await, pending) })
                .await
                .expect("graph installation task failed");
        let result = prepared
            .map_err(E::from)
            .and_then(|graph| grant().map(|()| graph));
        let granted = result.is_ok();
        blocking_io(move || pending.complete(granted, &[]))
            .await
            .map_err(|e| InsertionError::from_inner(&key, e.into()))?;
        entry.insert(&key, result?)?;
        self.notify_graph_mutated(&key);
        Ok(())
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
