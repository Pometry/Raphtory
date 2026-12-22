//! Keep both paths readable until an extension publishes the move. A fresh
//! destination preserves version numbers. On overwrite the destination's own
//! allocator gives the active version the first number, then the rest in order.

use super::{blocking_io, GraphClaim, InsertionError, Replaced, WorkDirWriteGuard};
use crate::{
    paths::{mark_dirty, InternalPathValidationError, REPLACED},
    GQLError,
};
use raphtory_api::core::storage::graph_folder::{
    GraphFolder, GraphFolderError, GraphPaths, DATA_PATH,
};
use std::{collections::BTreeSet, fs, io, path::Path};
use walkdir::WalkDir;

type Prepare = dyn Fn(&str, &str, Option<u32>) -> io::Result<BTreeSet<u32>> + Send + Sync;
type Retained = dyn Fn(&str, &str) + Send + Sync;

pub(super) struct MoveRetention {
    pub(super) prepare: Box<Prepare>,
    pub(super) retained: Box<Retained>,
}

impl MoveRetention {
    pub(super) async fn move_graph(
        &self,
        work_dir: WorkDirWriteGuard,
        claims: (GraphClaim, Option<GraphClaim>),
        from: &str,
        to: &str,
        overwrite: bool,
        granted: impl FnOnce() -> Result<(), GQLError>,
    ) -> Result<(), GQLError> {
        let err = |e: InternalPathValidationError| InsertionError::from_inner(to, e.into());
        let src = work_dir.path().join(from);
        let dst = work_dir.path().join(to);
        let active = src
            .active_version()
            .map_err(InternalPathValidationError::from)
            .map_err(err)?;
        let versions = (self.prepare)(from, to, (!overwrite).then_some(active))?;
        if !versions.contains(&active) {
            return Err(io::Error::other("the active source version is not published").into());
        }
        if overwrite
            && work_dir
                .dir
                .overwrite_keeps(to)
                .map_err(InternalPathValidationError::from)
                .map_err(err)?
                .is_none()
        {
            return Err(
                io::Error::other("the destination cannot retain its published version").into(),
            );
        }
        let folder = overwrite
            .then(|| work_dir.clone().validate_path_for_insert(to, true))
            .transpose()?;
        // If the request is cancelled the worker still owns both claims and the
        // directory lock. Its hidden copy is covered by the crash marker.
        let (copy, work_dir, _claims, dst, mut versions) = blocking_io(move || {
            let copy = stage(&src, &dst, &versions)?;
            Ok::<_, InternalPathValidationError>((copy, work_dir, claims, dst, versions))
        })
        .await
        .map_err(err)?;
        // From publication through the grant there is no cancellation point.
        if let Some(folder) = folder {
            folder.move_graph_from(&copy.aside)?;
            let pending = folder.finish_move()?;
            versions.remove(&active);
            let mut installed = Vec::new();
            let history = || -> Result<(), GraphFolderError> {
                for version in versions {
                    work_dir.dir.pick_version(&dst)?;
                    let writing = GraphFolder::from(&dst).init_swap()?;
                    let source = GraphFolder::from(&copy.aside).at_version(version);
                    writing.data_path()?.move_from(&source.data_path()?)?;
                    installed.push(writing.active_version()?);
                    let _ = writing.finish_inactive()?;
                }
                Ok(())
            };
            let result = history()
                .map_err(|e| GQLError::from(err(e.into())))
                .and_then(|()| granted());
            pending
                .complete_move(result.is_ok(), &installed)
                .map_err(err)?;
            copy.remove(work_dir.clone());
            result?;
        } else {
            fs::rename(&copy.aside, &dst)?;
            if let Err(refused) = granted() {
                fs::rename(&dst, &copy.aside)?;
                copy.remove(work_dir);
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

/// Copy each unique file once. Links between stages remain links in the
/// destination but a metadata write cannot modify the retained source.
fn stage(
    src: &Path,
    dst: &Path,
    versions: &BTreeSet<u32>,
) -> Result<Replaced, InternalPathValidationError> {
    let aside = dst.with_file_name(REPLACED);
    let marker = mark_dirty(&aside)?;
    fs::create_dir(&aside)?;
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
    Ok(Replaced { aside, marker })
}
