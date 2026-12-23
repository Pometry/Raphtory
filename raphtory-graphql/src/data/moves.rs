//! A move drains readers and acquires both claims before changing the directory.
//! Standalone servers rename the source. A retention hook instead leaves the
//! source in place and transfers its published history into the destination.

use super::{
    graph_name, Data, GraphClaim, GraphWrite, InsertionError, MutationErrorInner, WorkDir,
    WorkDirWriteGuard,
};
use crate::{
    graph::GraphWithVectors,
    paths::{
        create_dir_all_marked, mark_dirty, ExistingGraphFolder, InternalPathValidationError,
        PathValidationError, ValidGraphPaths, ValidPath, ValidWriteableGraphFolder, WriteMode,
        REPLACED,
    },
    rayon::{blocking_flush, blocking_io},
    GQLError,
};
use raphtory::prelude::AdditionOps;
use raphtory_api::core::storage::graph_folder::{
    GraphFolder, GraphFolderError, GraphPaths, DATA_PATH,
};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{error, warn};
use walkdir::WalkDir;

/// A validated move keeps both graph claims and the directory lock through publication.
struct LockedMove {
    work_dir: WorkDirWriteGuard,
    _claims: (GraphClaim, Option<GraphClaim>),
    src: PathBuf,
    dst: PathBuf,
    replace: bool,
}

impl Data {
    /// Wait for readers outside the directory lock. If a reader reopened either
    /// graph before we acquired the lock, release it and retry with reloads held.
    async fn lock_move(
        &self,
        path: &str,
        new_path: &str,
        overwrite: bool,
    ) -> Result<LockedMove, GQLError> {
        let io_err = |e: io::Error| InsertionError::from_inner(new_path, e.into());
        let check = || {
            self.check_write(path, GraphWrite::Other)?;
            self.check_write(new_path, GraphWrite::Other)
        };
        let mut came_back = None;
        loop {
            // A claim holder can need the directory lock to finish.
            drop(self.claim_lock(path).lock_owned().await);
            drop(self.claim_lock(new_path).lock_owned().await);
            check()?;
            // The graph that came back is taken out last, with queries kept from loading it again.
            let (first, last) = if came_back == Some(new_path) {
                (path, new_path)
            } else {
                (new_path, path)
            };
            if overwrite || came_back.is_some() {
                self.take_out_saved(first).await?;
            }
            // A query holding the first graph may still need to load the other.
            let _hold = came_back.map(|held| self.hold_reloads(held));
            self.take_out_saved(last).await?;
            // Always claim in path order before locking the directory.
            let (low, high) = (path.min(new_path), path.max(new_path));
            let Some(low_claim) = self.claim_graph(low) else {
                continue;
            };
            let high_claim = match self.claim_graph(high) {
                None if low != high => continue,
                claim => claim,
            };
            let work_dir = self.inner.work_dir.write().await;
            // The answer cannot change while the claims are held.
            check()?;
            let src = ExistingGraphFolder::try_from(work_dir.clone().into(), path)?
                .root()
                .to_path_buf();
            let dst = ValidPath::try_new(work_dir.to_path_buf(), new_path)?;
            let (is_graph, is_namespace) = (dst.is_graph(), dst.is_namespace());
            let dst = dst.into_path();
            let same = is_graph
                && fs::canonicalize(&dst).map_err(io_err)?
                    == fs::canonicalize(&src).map_err(io_err)?;
            if is_namespace {
                return Err(PathValidationError::NamespaceExistsError(new_path.into()).into());
            }
            if (same && self.work_dir().move_retention().is_some())
                || (is_graph && !same && !overwrite)
            {
                return Err(PathValidationError::GraphExistsError(new_path.into()).into());
            }
            let source_loaded = self.is_cached(path);
            if !source_loaded && !self.is_cached(new_path) {
                return Ok(LockedMove {
                    work_dir,
                    _claims: (low_claim, high_claim),
                    src,
                    dst,
                    replace: is_graph && !same,
                });
            }
            came_back = Some(if source_loaded { path } else { new_path });
        }
    }

    /// Rename under the directory lock, or copy when an extension retains the source.
    /// A move-retention hook supplies the complete set of versions to transfer.
    /// Refuse an overwrite when retention is required but the source inventory is unavailable.
    pub(crate) async fn move_graph(
        &self,
        path: &str,
        new_path: &str,
        overwrite: bool,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let locked = self.lock_move(path, new_path, overwrite).await?;
        let retention = self.work_dir().move_retention();
        if locked.replace && self.work_dir().retains_overwrites() && retention.is_none() {
            return Err(GQLError::WriteUnsupported {
                graph: new_path.into(),
            });
        }
        // Parent creation must keep both graph claims if the caller goes away.
        let locked = blocking_io(move || {
            let parent = locked
                .dst
                .parent()
                .ok_or(InternalPathValidationError::MissingParent)?;
            create_dir_all_marked(parent)?;
            Ok::<_, InternalPathValidationError>(locked)
        })
        .await
        .map_err(|e| InsertionError::from_inner(new_path, e.into()))?;

        match retention {
            Some(hooks) => {
                hooks
                    .move_graph(locked, &graph_name(path), &graph_name(new_path), granted)
                    .await?
            }
            None => locked.rename(path, new_path, granted)?,
        }
        self.notify_graph_mutated(path);
        self.notify_graph_mutated(new_path);
        Ok(())
    }

    /// Waits for the graph's users, then saves it; spawned, so a dropped request still saves it.
    async fn take_out_saved(&self, path: &str) -> Result<(), InsertionError> {
        let (data, key) = (self.clone(), path.to_owned());
        let taken = tokio::spawn(async move {
            let mut entry = data.inner.cache.take_active(&key).await;
            if let Some(graph) = entry.graph() {
                data.wait_for_readers(graph).await;
                save_graph(graph.clone())
                    .await
                    .inspect_err(|_| graph.set_dirty(true))?;
                entry.clear();
            }
            Ok::<_, MutationErrorInner>(())
        });
        let taken = taken.await.map_err(io::Error::other);
        let err = |err: MutationErrorInner| InsertionError::from_inner(path, err);
        taken.map_err(|e| err(e.into()))?.map_err(err)?;
        self.release_versions(path, |_| true).await;
        Ok(())
    }
}

impl LockedMove {
    fn rename(
        self,
        path: &str,
        new_path: &str,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let io_err = |e: io::Error| InsertionError::from_inner(new_path, e.into());
        let (src, dst) = (&self.src, &self.dst);
        // No await from here on: a dropped request cannot stop part way.
        let replaced = self
            .replace
            .then(|| Replaced::set_aside(dst))
            .transpose()
            .map_err(|e| InsertionError::from_inner(new_path, e.into()))?;
        let moved = match fs::rename(src, dst) {
            Err(err) => Err(io_err(err).into()),
            Ok(()) => granted().or_else(|refused| {
                fs::rename(dst, src).map_err(|err| {
                    error!(
                        "Graph {path} stayed at {new_path} without its grant ({refused}): {err}"
                    );
                    io_err(err)
                })?;
                Err(refused)
            }),
        };
        if let Some(replaced) = replaced {
            match &moved {
                Ok(()) => replaced.remove(self.work_dir),
                Err(_) if !dst.exists() => replaced.put_back(dst),
                Err(_) => replaced.keep(new_path),
            }
        }
        moved
    }
}

/// Saves `graph` to its folder, writes held only in memory included, so a rename takes them along.
async fn save_graph(graph: GraphWithVectors) -> Result<(), MutationErrorInner> {
    let saved = blocking_flush(move || match graph.is_dirty() {
        true => graph.persist(),
        false if graph.graph().core_graph().is_immutable() => Ok(()),
        false => graph.graph().flush(),
    });
    Ok(saved.await.map_err(io::Error::other)??)
}

/// A graph a move renamed to a hidden sibling, under a crash marker that names it.
struct Replaced {
    aside: PathBuf,
    marker: PathBuf,
}

impl Replaced {
    fn set_aside(dst: &Path) -> Result<Self, InternalPathValidationError> {
        let replaced = Self::marked(dst)?;
        if let Err(err) = fs::rename(dst, &replaced.aside) {
            fs::remove_file(&replaced.marker)?;
            return Err(err.into());
        }
        Ok(replaced)
    }

    fn marked(dst: &Path) -> Result<Self, InternalPathValidationError> {
        let aside = dst.with_file_name(REPLACED);
        let marker = mark_dirty(&aside)?;
        Ok(Self { aside, marker })
    }

    fn put_back(self, dst: &Path) {
        match fs::rename(&self.aside, dst).and_then(|()| fs::remove_file(&self.marker)) {
            Ok(()) => {}
            Err(err) => error!("Failed to put back {}: {err}", dst.display()),
        }
    }

    /// Leaves the graph on disk under a name of its own, out of reach of the crash cleanup.
    fn keep(self, new_path: &str) {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis());
        let kept = self.aside.with_file_name(format!("{REPLACED}-{millis}"));
        let at = match fs::rename(&self.aside, &kept) {
            Ok(()) => kept,
            Err(_) => self.aside,
        };
        if let Err(err) = fs::remove_file(&self.marker) {
            error!("Failed to remove {}: {err}", self.marker.display());
        }
        error!(
            "Graph {new_path} was replaced by a failed move and is kept at {}",
            at.display()
        );
    }

    /// Runs on after the request, holding `work_dir` until the graph is gone.
    fn remove(self, work_dir: WorkDirWriteGuard) {
        tokio::task::spawn_blocking(move || {
            let _held = work_dir;
            let removed =
                fs::remove_dir_all(&self.aside).and_then(|()| fs::remove_file(&self.marker));
            if let Err(err) = removed {
                warn!(
                    "Failed to remove {}, left to clean up: {err}",
                    self.aside.display()
                );
            }
        });
    }
}

type Prepare = dyn Fn(&str, &str, Option<u32>) -> io::Result<BTreeSet<u32>> + Send + Sync;
type Retained = dyn Fn(&str, &str) + Send + Sync;

pub(super) struct MoveRetention {
    pub(super) prepare: Box<Prepare>,
    pub(super) retained: Box<Retained>,
}

impl MoveRetention {
    /// Fresh destinations keep source numbers. An overwrite allocates the active
    /// version first, followed by the remaining versions in order.
    async fn move_graph(
        &self,
        locked: LockedMove,
        from: &str,
        to: &str,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let err = |e: InternalPathValidationError| InsertionError::from_inner(to, e.into());
        let graph_err = |e: GraphFolderError| err(e.into());
        let active = locked.src.active_version().map_err(graph_err)?;
        let versions = (self.prepare)(from, to, (!locked.replace).then_some(active))?;
        if !versions.contains(&active) {
            return Err(io::Error::other("the active source version is not published").into());
        }
        let folder = if locked.replace {
            Some(ValidWriteableGraphFolder::try_new(
                locked.work_dir.clone(),
                to,
                WriteMode::RetainedMove,
            )?)
        } else {
            None
        };
        // If the request is cancelled the worker still owns both claims and the
        // directory lock. Its hidden copy is covered by the crash marker.
        let (copy, locked, mut versions) = blocking_io(move || {
            let copy = stage(&locked.src, &locked.dst, &versions)?;
            Ok::<_, InternalPathValidationError>((copy, locked, versions))
        })
        .await
        .map_err(err)?;
        let LockedMove { work_dir, dst, .. } = &locked;
        // From publication through the grant there is no cancellation point.
        if let Some(folder) = folder {
            folder.move_graph_from(&copy.aside)?;
            let pending = folder.finish_move()?;
            versions.remove(&active);
            let mut installed = Vec::new();
            let result = install_history(&work_dir.dir, &copy.aside, dst, versions, &mut installed)
                .map_err(|e| GQLError::from(graph_err(e)))
                .and_then(|()| granted());
            pending.complete(result.is_ok(), &installed).map_err(err)?;
            copy.remove(work_dir.clone());
            result?;
        } else {
            fs::rename(&copy.aside, dst)?;
            if let Err(refused) = granted() {
                fs::rename(dst, &copy.aside)?;
                copy.remove(work_dir.clone());
                return Err(refused);
            }
            // The marker names only the now-empty scratch location. A cleanup
            // failure must not suppress the callback for an installed target.
            if let Err(error) = fs::remove_file(&copy.marker) {
                tracing::warn!("Failed to remove {}: {error}", copy.marker.display());
            }
        }
        (self.retained)(from, to);
        Ok(())
    }
}

/// Record each allocated version before finishing it so rollback covers a
/// failure during the final sync as well as a later grant refusal.
fn install_history(
    work_dir: &WorkDir,
    staged: &Path,
    dst: &Path,
    versions: BTreeSet<u32>,
    installed: &mut Vec<u32>,
) -> Result<(), GraphFolderError> {
    for version in versions {
        work_dir.pick_version(dst)?;
        let writing = GraphFolder::from(dst).init_swap()?;
        let source = GraphFolder::from(staged).at_version(version);
        writing.data_path()?.move_from(&source.data_path()?)?;
        installed.push(writing.active_version()?);
        let _ = writing.finish_inactive()?;
    }
    Ok(())
}

/// Keep the destination independent of the source. On Unix, copy each inode
/// once and recreate the hard links shared between destination stages.
fn stage(
    src: &Path,
    dst: &Path,
    versions: &BTreeSet<u32>,
) -> Result<Replaced, InternalPathValidationError> {
    let staged = Replaced::marked(dst)?;
    let aside = &staged.aside;
    fs::create_dir(aside)?;
    fs::copy(src.root_raph_path(), aside.root_raph_path())?;
    #[cfg(unix)]
    let mut links = std::collections::HashMap::new();
    for version in versions {
        let data = src.join(format!("{DATA_PATH}{version}"));
        for entry in WalkDir::new(data).follow_root_links(false) {
            let entry = entry.map_err(io::Error::from)?;
            let target = aside.join(entry.path().strip_prefix(src)?);
            if entry.file_type().is_dir() {
                fs::create_dir(target)?;
                continue;
            }
            if !entry.file_type().is_file() {
                return Err(io::Error::other("cannot move a graph with special files").into());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let meta = entry.metadata().map_err(io::Error::from)?;
                if meta.nlink() > 1 {
                    if let Some(first) = links.insert((meta.dev(), meta.ino()), target.clone()) {
                        fs::hard_link(first, target)?;
                        continue;
                    }
                }
            }
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(staged)
}
