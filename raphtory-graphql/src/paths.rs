// Path validation errors are large (~136 bytes) but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    data::{ReadHold, WorkDirGuard, WorkDirWriteGuard},
    rayon::{blocking_compute, blocking_io},
    GQLError,
};
use futures_util::io;
use raphtory::{
    db::api::{
        storage::storage::{Args, Extension, PersistenceStrategy},
        view::{internal::InternalStorageOps, MaterializedGraph},
    },
    errors::{GraphError, InvalidPathReason},
    prelude::{AdditionOps, GraphViewOps},
    serialise::{
        metadata::{build_graph_metadata, replace_graph_in_folder},
        StableDecode,
    },
};
use raphtory_api::core::storage::graph_folder::{
    read_zip_graph_meta, GraphFolder, GraphFolderError, GraphMetadata, GraphPaths, Metadata,
    RelativePath, WriteableGraphFolder, ROOT_RAPH_PATH,
};

/// Crash-recovery marker for an in-progress directory operation.
pub(crate) const DIRTY_DIRECTORY: &str = ".dirty_directory";
/// Where an overwriting move keeps the graph it replaces until the move is done.
pub(crate) const REPLACED: &str = ".replaced";

use std::{
    cmp::Ordering,
    fs,
    fs::File,
    future::Future,
    io::{ErrorKind, Read, Seek, Write},
    ops::Deref,
    panic::Location,
    path::{Component, Path, PathBuf, StripPrefixError},
};
use tracing::{error, warn};
use zip::ZipArchive;

pub trait ValidGraphPaths {
    fn local_path(&self) -> &str;

    fn graph_folder(&self) -> &impl GraphPaths;

    fn with_internal_errors<R: WithPath>(
        &self,
        fun: impl FnOnce() -> R,
    ) -> Result<R::Value, PathValidationError> {
        fun().with_path(self.local_path())
    }

    async fn with_internal_errors_async<R: WithPath>(
        &self,
        future: impl Future<Output = R>,
    ) -> Result<R::Value, PathValidationError> {
        future.await.with_path(self.local_path())
    }

    fn get_graph_name(&self) -> Result<String, PathValidationError> {
        let path: &Path = self.local_path().as_ref();
        let name = self.with_internal_errors(|| {
            let last_component: Component = path
                .components()
                .next_back()
                .ok_or(InvalidPathReason::PathNotParsable)?;
            match last_component {
                Component::Normal(value) => Ok::<_, InvalidPathReason>(
                    value
                        .to_str()
                        .map(|s| s.to_string())
                        .ok_or(InvalidPathReason::PathNotParsable)?,
                ),
                Component::Prefix(_)
                | Component::RootDir
                | Component::CurDir
                | Component::ParentDir => Err(InvalidPathReason::PathNotParsable)?,
            }
        })?;

        Ok(name)
    }

    async fn created(&self) -> Result<i64, PathValidationError> {
        let cloned = self.graph_folder().root().to_path_buf();
        self.with_internal_errors_async(blocking_io(move || cloned.created()))
            .await
    }

    async fn last_opened(&self) -> Result<i64, PathValidationError> {
        let folder = pinned(self)?;
        self.with_internal_errors_async(blocking_io(move || folder.last_opened()))
            .await
    }

    async fn last_updated(&self) -> Result<i64, PathValidationError> {
        let folder = pinned(self)?;
        self.with_internal_errors_async(blocking_io(move || folder.last_updated()))
            .await
    }

    async fn read_metadata(&self) -> Result<GraphMetadata, PathValidationError> {
        let folder = pinned(self)?;
        blocking_compute(move || folder.read_graph_meta().map(|graph_meta| graph_meta.meta))
            .await
            .with_path(self.local_path())?
            .with_path(self.local_path())
    }
}

/// The folder of `paths` at its pinned version (no IO when pinned), so one listing never mixes
/// versions.
fn pinned<P: ValidGraphPaths + ?Sized>(paths: &P) -> Result<GraphFolder, PathValidationError> {
    let folder = paths.graph_folder();
    let version = folder.active_version().with_path(paths.local_path())?;
    Ok(GraphFolder::from(folder.root()).at_version(version))
}

pub struct ValidPath(PathBuf);

/// Rejects spellings that `Path::components` would normalise to another path's folder.
fn validate_spelling(relative_path: &str) -> Result<(), InvalidPathReason> {
    if relative_path.contains(r"//") {
        return Err(InvalidPathReason::DoubleForwardSlash);
    }
    if relative_path.contains(r"\") {
        return Err(InvalidPathReason::BackslashError);
    }
    if relative_path.ends_with('/') {
        return Err(InvalidPathReason::TrailingSlash);
    }
    if relative_path.split('/').any(|part| part == ".") {
        return Err(InvalidPathReason::CurDirNotAllowed);
    }
    Ok(())
}

fn valid_path_inner(
    base_path: PathBuf,
    relative_path: &str,
) -> Result<PathBuf, InternalPathValidationError> {
    ensure_clean_folder(&base_path)?;
    let mut full_path = base_path.clone();
    let user_facing_path: &Path = relative_path.as_ref();

    validate_spelling(relative_path)?;

    // fail if any component is a Prefix (C://), tries to access root,
    // tries to access a parent dir or is a symlink which could break out of the working dir
    for component in user_facing_path.components() {
        extend_and_validate(&mut full_path, component)?;
    }

    Ok(full_path)
}

impl ValidPath {
    pub fn try_new(base_path: PathBuf, relative_path: &str) -> Result<Self, PathValidationError> {
        let full_path = valid_path_inner(base_path, relative_path).with_path(relative_path)?;
        Ok(ValidPath(full_path))
    }

    /// path exists and is a graph
    pub fn is_graph(&self) -> bool {
        self.0.exists() && self.0.join(ROOT_RAPH_PATH).is_file()
    }

    /// path exists and is a namespace
    pub fn is_namespace(&self) -> bool {
        self.0.exists() && !self.0.join(ROOT_RAPH_PATH).is_file()
    }

    pub fn into_path(self) -> PathBuf {
        self.0
    }
}

/// Validate a path for use as a *new* namespace directory.
///
/// Returns the absolute path that should be created. Does not create the
/// target directory. Errors when the path is empty, contains invalid
/// components, or already exists as either a graph folder or a namespace
/// directory.
pub fn validate_path_for_namespace_create(
    base_path: PathBuf,
    relative_path: &str,
) -> Result<PathBuf, PathValidationError> {
    if relative_path.is_empty() {
        return Err(PathValidationError::EmptyPath);
    }
    let valid = ValidPath::try_new(base_path, relative_path)?;
    if valid.is_graph() {
        return Err(PathValidationError::GraphExistsError(
            relative_path.to_string(),
        ));
    }
    if valid.is_namespace() {
        return Err(PathValidationError::NamespaceExistsError(
            relative_path.to_string(),
        ));
    }
    Ok(valid.into_path())
}

#[derive(Clone, Debug, PartialOrd, PartialEq, Ord, Eq)]
pub struct ExistingGraphFolder {
    pub(crate) folder: ValidGraphFolder,
}

impl ExistingGraphFolder {
    pub fn unlock(self) -> UnlockedGraphFolder {
        UnlockedGraphFolder {
            global_path: self.folder.global_path,
            local_path: self.folder.local_path,
        }
    }

    /// The version this folder is pinned to.
    pub fn version(&self) -> u32 {
        self.folder.global_path.version().expect(PINNED)
    }

    /// Pin this folder to `version`, which must be a finished version on disk.
    pub(crate) fn with_version(mut self, version: u32) -> Result<Self, GraphError> {
        self.graph_folder().check_version(version)?;
        self.folder.global_path = self.folder.global_path.at_version(version);
        Ok(self)
    }

    /// This folder as readers get it: at the version a read hold gives, or missing if it hides it.
    pub(crate) fn served(self) -> Result<Self, GQLError> {
        match self
            .folder
            .work_dir_guard
            .hold(self.local_path(), self.version())
        {
            Some(ReadHold::At(version)) if version != self.version() => {
                Ok(self.with_version(version)?)
            }
            Some(ReadHold::Hidden) => {
                Err(PathValidationError::GraphNotExistsError(self.local_path().into()).into())
            }
            _ => Ok(self),
        }
    }
}

const PINNED: &str = "served folders are pinned when validated";

impl ValidGraphPaths for ExistingGraphFolder {
    fn local_path(&self) -> &str {
        self.folder.local_path()
    }

    fn graph_folder(&self) -> &impl GraphPaths {
        self.folder.graph_folder()
    }
}

impl Deref for ExistingGraphFolder {
    type Target = ValidGraphFolder;

    fn deref(&self) -> &Self::Target {
        &self.folder
    }
}

impl ExistingGraphFolder {
    pub fn try_from(
        work_dir_guard: WorkDirGuard,
        relative_path: &str,
    ) -> Result<Self, PathValidationError> {
        let path = ValidPath::try_new(work_dir_guard.to_path_buf(), relative_path)?;
        Self::try_from_valid(work_dir_guard, path, relative_path)
    }

    pub fn try_from_valid(
        work_dir_guard: WorkDirGuard,
        full_path: ValidPath,
        relative_path: &str,
    ) -> Result<Self, PathValidationError> {
        let graph_folder: GraphFolder = full_path.into_path().into();
        let Ok(version) = graph_folder.active_version() else {
            return Err(PathValidationError::GraphNotExistsError(
                relative_path.to_string(),
            ));
        };
        let graph_folder = graph_folder.at_version(version);
        if graph_folder.has_graph() {
            Ok(Self {
                folder: ValidGraphFolder {
                    global_path: graph_folder,
                    local_path: relative_path.to_owned(),
                    work_dir_guard,
                },
            })
        } else {
            Err(PathValidationError::GraphNotExistsError(
                relative_path.to_string(),
            ))
        }
    }
}

#[derive(Clone, Debug, PartialOrd, PartialEq, Ord, Eq)]
pub struct ValidGraphFolder {
    global_path: GraphFolder,
    local_path: String,
    work_dir_guard: WorkDirGuard,
}

#[derive(Clone, Debug, PartialOrd, PartialEq, Ord, Eq)]
pub struct UnlockedGraphFolder {
    global_path: GraphFolder,
    local_path: String,
}

impl UnlockedGraphFolder {
    /// The version of the data folder this is pinned to.
    pub fn version(&self) -> u32 {
        self.global_path.version().expect(PINNED)
    }

    /// The graph's folder, holding all its versions.
    pub fn root(&self) -> &Path {
        self.global_path.root()
    }

    /// this function doesn't currently lock the folder, it is expected that the caller already holds the necessary locks
    pub(crate) fn replace_graph_data(
        &self,
        graph: MaterializedGraph,
    ) -> Result<(), PathValidationError> {
        self.with_internal_errors(|| {
            if let Some(path) = graph.disk_storage_path() {
                if path != self.global_path.graph_path()? {
                    return Err(InternalPathValidationError::MismatchedGraphPath);
                }

                let old_graph_meta = self.global_path.read_graph_meta()?;

                let graph_meta = Metadata {
                    path: self.global_path.relative_graph_path()?,
                    meta: build_graph_metadata(&graph),
                    src_version: old_graph_meta.src_version,
                    src_event_id: old_graph_meta.src_event_id,
                };

                self.global_path.write_graph_meta(graph_meta)?;
            } else {
                replace_graph_in_folder(&self.global_path.data_path()?, graph)?;
            }

            Ok(())
        })
    }
}

impl ValidGraphPaths for UnlockedGraphFolder {
    fn local_path(&self) -> &str {
        &self.local_path
    }

    fn graph_folder(&self) -> &impl GraphPaths {
        &self.global_path
    }
}

fn validate_component(component: Component<'_>) -> Result<&str, InvalidPathReason> {
    match component {
        Component::Prefix(_) => Err(InvalidPathReason::RootNotAllowed),
        Component::RootDir => Err(InvalidPathReason::RootNotAllowed),
        Component::CurDir => Err(InvalidPathReason::CurDirNotAllowed),
        Component::ParentDir => Err(InvalidPathReason::ParentDirNotAllowed),
        Component::Normal(component) => {
            let component_str = component
                .to_str()
                .ok_or(InvalidPathReason::PathNotParsable)?;

            if component_str.starts_with(".") {
                Err(InvalidPathReason::HiddenPathNotAllowed)
            } else {
                Ok(component_str)
            }
        }
    }
}

fn extend_and_validate(
    path: &mut PathBuf,
    component: Component,
) -> Result<(), InternalPathValidationError> {
    let component = validate_component(component)?;

    // Check if the path being extended already contains a graph.
    if path.join(ROOT_RAPH_PATH).is_file() {
        return Err(InvalidPathReason::ParentIsGraph.into());
    }

    path.push(component);

    if path.is_symlink() {
        return Err(InvalidPathReason::SymlinkNotAllowed.into());
    }

    ensure_clean_folder(&path)?;

    Ok(())
}

#[derive(Clone, Debug)]
pub struct NewPath {
    path: PathBuf,
    cleanup: Option<CleanupPath>,
}

impl NewPath {
    pub fn is_new(&self) -> bool {
        self.cleanup.is_some()
    }
}

impl PartialEq for NewPath {
    fn eq(&self, other: &Self) -> bool {
        self.path.eq(&other.path)
    }
}

impl PartialOrd for NewPath {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.path.partial_cmp(&other.path)
    }
}

pub(crate) fn create_valid_path(
    base_path: PathBuf,
    relative_path: &str,
) -> Result<NewPath, InternalPathValidationError> {
    ensure_clean_folder(&base_path)?;
    let user_facing_path = PathBuf::from(relative_path);

    validate_spelling(relative_path)?;

    let mut full_path = base_path.clone();
    let mut cleanup_marker = None;
    // fail if any component is a Prefix (C://), tries to access root,
    // tries to access a parent dir or is a symlink which could break out of the working dir
    for component in user_facing_path.components() {
        match extend_and_validate(&mut full_path, component) {
            Ok(_) => {
                if !full_path.exists() && cleanup_marker.is_none() {
                    cleanup_marker = Some(CleanupPath {
                        path: full_path.clone(),
                        dirty_marker: mark_dirty(&full_path)?,
                    });
                    fs::create_dir(&full_path)?;
                }
            }
            Err(error) => {
                if let Some(created_path) = cleanup_marker {
                    created_path.cleanup()?;
                }
                return Err(error);
            }
        }
    }
    Ok(NewPath {
        path: full_path,
        cleanup: cleanup_marker,
    })
}

#[derive(Debug, Clone)]
struct CleanupPath {
    path: PathBuf,
    dirty_marker: PathBuf,
}

impl CleanupPath {
    fn persist(&self) -> Result<(), InternalPathValidationError> {
        fs::remove_file(&self.dirty_marker)?;
        Ok(())
    }

    fn cleanup(&self) -> Result<(), InternalPathValidationError> {
        fs::remove_dir_all(&self.path)?;
        fs::remove_file(&self.dirty_marker)?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct ValidWriteableGraphFolder {
    work_dir_write_guard: WorkDirWriteGuard,
    global_path: WriteableGraphFolder,
    local_path: String,
    dirty_marker: Option<CleanupPath>,
    /// Replaces a graph, so the work dir may keep one of its versions.
    overwrite: bool,
    defer_cleanup: bool,
}

impl ValidGraphPaths for ValidWriteableGraphFolder {
    fn local_path(&self) -> &str {
        &self.local_path
    }

    fn graph_folder(&self) -> &impl GraphPaths {
        &self.global_path
    }
}

fn require_kept_version(keep: Option<u32>) -> Result<u32, GraphFolderError> {
    keep.ok_or_else(|| {
        io::Error::other("the destination cannot retain its published version").into()
    })
}

impl ValidWriteableGraphFolder {
    pub(crate) fn try_new(
        work_dir_write_guard: WorkDirWriteGuard,
        relative_path: &str,
    ) -> Result<Self, PathValidationError> {
        let path = create_valid_path(work_dir_write_guard.to_path_buf(), relative_path).map_err(
            |error| PathValidationError::InternalError {
                graph: relative_path.to_string(),
                error,
            },
        )?;

        if path.cleanup.is_none() {
            return Err(PathValidationError::GraphExistsError(
                relative_path.to_string(),
            ));
        }

        Self::new(work_dir_write_guard, path, relative_path, false)
    }

    pub(crate) fn try_existing_or_new(
        work_dir_write_guard: WorkDirWriteGuard,
        relative_path: &str,
        require_retention: bool,
    ) -> Result<Self, PathValidationError> {
        let path = create_valid_path(work_dir_write_guard.to_path_buf(), relative_path)
            .with_path(relative_path)?;
        Self::new(work_dir_write_guard, path, relative_path, require_retention)
    }

    fn new(
        work_dir_write_guard: WorkDirWriteGuard,
        valid_path: NewPath,
        graph_name: &str,
        require_retention: bool,
    ) -> Result<Self, PathValidationError> {
        let is_new = valid_path.is_new();
        let graph_folder = GraphFolder::from(valid_path.path);

        if !is_new && !graph_folder.has_graph() {
            return Err(PathValidationError::InternalError {
                graph: graph_name.to_string(),
                error: InternalPathValidationError::GraphIsNamespace,
            });
        }

        let refused = |error| PathValidationError::VersionRefused {
            graph: graph_name.to_string(),
            error,
        };
        // Asked before the number is picked: it may refuse the overwrite.
        if !is_new {
            let keep = work_dir_write_guard
                .dir
                .overwrite_keeps(graph_name)
                .map_err(refused)?;
            if require_retention {
                require_kept_version(keep).map_err(refused)?;
            }
            graph_folder.check_overwrite().map_err(refused)?;
        }
        // Only the first missing folder of the path is made above; the picker reads this one.
        fs::create_dir_all(graph_folder.root()).with_path(graph_name)?;
        let picked = work_dir_write_guard.dir.pick_version(graph_folder.root());
        if picked.is_err() {
            // A refused new graph must not leave its empty folder behind.
            if let Some(created) = &valid_path.cleanup {
                created.cleanup().with_path(graph_name)?;
            }
        }
        picked.map_err(refused)?;
        let data_path = graph_folder.init_swap().with_path(graph_name)?;

        Ok(Self {
            work_dir_write_guard,
            global_path: data_path,
            dirty_marker: valid_path.cleanup,
            local_path: graph_name.to_owned(),
            overwrite: !is_new,
            defer_cleanup: false,
        })
    }

    /// Absolute path to the graph folder.
    pub fn graph_path(&self) -> Result<PathBuf, PathValidationError> {
        self.with_internal_errors(|| self.global_path.graph_path())
    }

    /// write graph data to folder (returns a flag to indicate if the graph should be considered dirty)
    pub fn write_graph_data(
        &self,
        graph: MaterializedGraph,
        args: Args,
    ) -> Result<(bool, MaterializedGraph), PathValidationError> {
        self.with_internal_errors(|| -> Result<_, InternalPathValidationError> {
            let is_dirty = if Extension::disk_storage_enabled() {
                let graph_path = self.graph_folder().graph_path()?;

                if graph
                    .disk_storage_path()
                    .is_some_and(|path| path == graph_path)
                {
                    let old_graph_meta = self.global_path.read_graph_meta()?;

                    let graph_meta = Metadata {
                        path: self.global_path.relative_graph_path()?,
                        meta: build_graph_metadata(&graph),
                        src_version: old_graph_meta.src_version,
                        src_event_id: old_graph_meta.src_event_id,
                    };

                    self.global_path.write_graph_meta(graph_meta)?;

                    (true, graph)
                } else {
                    let new_graph = graph.materialize_at_with_config(self.graph_folder(), args)?;

                    (true, new_graph)
                }
            } else {
                replace_graph_in_folder(&self.global_path.data_path()?, graph.clone())?;

                (false, graph)
            };

            Ok(is_dirty)
        })
    }

    pub fn write_graph_bytes<R: Read + Seek + Send + 'static>(
        &self,
        bytes: R,
        args: Args,
    ) -> Result<(), PathValidationError> {
        self.with_internal_errors(|| {
            let mut zip = ZipArchive::new(bytes)?;
            let disk_storage_enabled = Extension::disk_storage_enabled();
            let is_diskgraph = read_zip_graph_meta(&mut zip)?.meta.is_diskgraph;

            if is_diskgraph && !disk_storage_enabled {
                return Err(GraphError::DiskGraphNotEnabled);
            }

            if is_diskgraph || !disk_storage_enabled {
                // already in the format this server stores: extract with no re-ingest
                self.global_path
                    .data_path()?
                    .unzip_to_folder(zip.into_inner())?;
            } else {
                MaterializedGraph::decode_from_zip_at(zip, self.graph_folder(), args)?.flush()?;
            }

            Ok::<_, GraphError>(())
        })
    }

    /// Moves the graph data of the graph folder at `source` in, without rewriting it.
    pub fn move_graph_from(&self, source: &impl GraphPaths) -> Result<(), PathValidationError> {
        self.with_internal_errors(|| {
            self.global_path
                .data_path()?
                .move_from(&source.data_path()?)
        })
    }

    /// A failed finish can occur either side of the pointer rename. Discard a staged
    /// copy before the rename, or restore the previous pointer after it.
    pub(crate) fn finish_move(mut self) -> Result<PendingGrant, PathValidationError> {
        let pending = self.pending_grant()?;
        let version = self
            .global_path
            .active_version()
            .with_path(&self.local_path)?;
        // Without the marker, grant cleanup would remove the entire moved history.
        let finished = self
            .work_dir_write_guard
            .dir
            .overwrite_keeps(&self.local_path)
            .and_then(require_kept_version)
            .and_then(|kept| self.global_path.clone().finish_keeping(kept))
            .with_path(&self.local_path);
        if let Err(error) = finished {
            let active = self
                .global_path
                .root()
                .active_version()
                .with_path(&self.local_path)?;
            if active == version {
                pending.complete(false).with_path(&self.local_path)?;
            } else {
                self.global_path.discard().with_path(&self.local_path)?;
            }
            return Err(error);
        }
        Ok(pending)
    }

    /// Keep the destination locked and its old versions intact until the creator's
    /// grant is decided, even when no extension requests a retained version.
    pub(crate) fn pending_grant(&mut self) -> Result<PendingGrant, PathValidationError> {
        let root = self.global_path.root();
        let previous = self
            .overwrite
            .then(|| root.active_version())
            .transpose()
            .with_path(&self.local_path)?;
        self.defer_cleanup = true;
        Ok(PendingGrant {
            _guard: self.work_dir_write_guard.clone(),
            finished: false,
            folder: GraphFolder::from(root),
            previous,
        })
    }

    /// Swap old and new data and delete the old graph, unless the work dir keeps a replaced version
    pub fn finish(self) -> Result<ValidGraphFolder, PathValidationError> {
        let cleanup_old = !self.defer_cleanup;
        // Asked again: what the graph serves may have changed during the build.
        let keep = match self.overwrite {
            true => self
                .work_dir_write_guard
                .dir
                .overwrite_keeps(&self.local_path),
            false => Ok(None),
        };
        let data_path = match keep.with_path(&self.local_path)? {
            Some(kept) => self.global_path.finish_keeping(kept),
            None => self.global_path.finish(cleanup_old),
        }
        .with_path(&self.local_path)?;

        if let Some(cleanup) = self.dirty_marker.as_ref() {
            cleanup.persist().with_path(&self.local_path)?;
        }

        Ok(ValidGraphFolder {
            work_dir_guard: self.work_dir_write_guard.into(),
            global_path: data_path,
            local_path: self.local_path,
        })
    }
}

pub(crate) struct PendingGrant {
    _guard: WorkDirWriteGuard,
    finished: bool,
    folder: GraphFolder,
    previous: Option<u32>,
}

// A cancelled caller never receives the installer’s result. Restore the original
// graph before releasing the write lock, even when cancellation races a blocking write.
impl Drop for PendingGrant {
    fn drop(&mut self) {
        if !self.finished {
            if let Err(error) = self.finish(false, &[]) {
                error!(?error, path = ?self.folder.root(), "Failed to undo cancelled graph installation");
            }
        }
    }
}

impl PendingGrant {
    pub(crate) fn complete(self, granted: bool) -> Result<(), InternalPathValidationError> {
        self.complete_move(granted, &[])
    }

    /// A move may install additional inactive versions before its grant is decided.
    pub(crate) fn complete_move(
        mut self,
        granted: bool,
        installed: &[u32],
    ) -> Result<(), InternalPathValidationError> {
        self.finished = true;
        self.finish(granted, installed)
    }

    fn finish(&self, granted: bool, installed: &[u32]) -> Result<(), InternalPathValidationError> {
        let root = self.folder.root();
        let Some(previous) = self.previous else {
            if !granted && root.root_raph_path().try_exists()? {
                let dirty = mark_dirty(root)?;
                fs::remove_dir_all(root)?;
                fs::remove_file(dirty)?;
            }
            return Ok(());
        };

        let replaced = self.folder.replaced()?;
        if granted {
            // An extension resolves its own marker when the overwrite commits.
            if replaced.is_none() {
                self.folder.remove_inactive_versions(|_| true)?;
            }
        } else {
            let failed = root.active_version()?;
            if failed == previous && replaced.is_none() {
                // Preparation failed before installing a pointer. The next swap reclaims it.
                return Ok(());
            }
            if let Some(marker) = replaced {
                self.folder.resolve_replaced(marker.kept, previous, |_| {
                    std::iter::once(failed)
                        .chain(installed.iter().copied())
                        .collect()
                })?;
            } else {
                root.set_active_version(previous)?;
                self.folder
                    .remove_inactive_versions(|v| v == failed || installed.contains(&v))?;
            }
        }
        Ok(())
    }
}

#[derive(thiserror::Error, Debug)]
pub enum InternalPathValidationError {
    #[error(transparent)]
    InvalidPath(#[from] InvalidPathReason),
    #[error(transparent)]
    IOError(io::Error),
    #[error("Graph path should not be nested: {0}")]
    NestedPath(PathBuf),
    #[error("Graph metadata file does not exist")]
    MissingMetadataFile,
    #[error("Reading path from metadata failed: {0}")]
    InvalidMetadata(#[from] serde_json::Error),
    #[error(transparent)]
    GraphError(#[from] GraphError),
    #[error(transparent)]
    GraphFolderError(#[from] GraphFolderError),
    #[error("Graph path should always have a parent")]
    MissingParent,
    #[error(transparent)]
    Compute(#[from] crate::rayon::ComputeError),
    #[error(transparent)]
    StripPrefix(#[from] StripPrefixError),
    #[error("Expected a graph but found a namespace")]
    GraphIsNamespace,
    #[error("Expected a namespace but found a graph")]
    NamespaceIsGraph,
    #[error("The path provided contains non-UTF8 characters.")]
    NonUTFCharacters,
    #[error("Relative path from metadata is empty")]
    EmptyRelativePath,
    #[error("Relative path from metadata has more than one component")]
    RelativePathMultipleComponents,
    #[error("Mismatched graph paths when updating metadata")]
    MismatchedGraphPath,
}

impl From<io::Error> for InternalPathValidationError {
    #[track_caller]
    fn from(value: io::Error) -> Self {
        let location = Location::caller();
        error!("Unexpected IO failure at {location}: {}", value);
        InternalPathValidationError::IOError(value)
    }
}

#[derive(thiserror::Error, Debug)]
pub enum PathValidationError {
    #[error("Path is empty")]
    EmptyPath,
    #[error("Namespace '{0}' already exists")]
    NamespaceExistsError(String),
    #[error("Graph '{0}' already exists")]
    GraphExistsError(String),
    #[error("Graph '{0}' does not exist")]
    GraphNotExistsError(String),
    #[error("'{0}' does not exist as a namespace")]
    NamespaceDoesNotExist(String),
    #[error("Invalid path '{graph}': {reason}")]
    InvalidPath {
        graph: String,
        reason: InvalidPathReason,
    },
    #[error("Graph '{graph}' is corrupted: {error}")]
    InternalError {
        graph: String,
        error: InternalPathValidationError,
    },
    #[error("Unexpected IO error for graph '{graph}': {error}")]
    IOError { graph: String, error: io::Error },
    #[error("Graph '{graph}' could not be given a version: {error}")]
    VersionRefused {
        graph: String,
        error: GraphFolderError,
    },
}

pub trait WithPath {
    type Value;
    fn with_path(self, graph: impl Into<String>) -> Result<Self::Value, PathValidationError>;
}

impl<V, E: Into<InternalPathValidationError>> WithPath for Result<V, E> {
    type Value = V;

    fn with_path(self, graph: impl Into<String>) -> Result<V, PathValidationError> {
        self.map_err(move |error| {
            let error = error.into();
            let graph = graph.into();

            match error {
                InternalPathValidationError::InvalidPath(reason) => {
                    PathValidationError::InvalidPath { graph, reason }
                }
                _ => PathValidationError::InternalError { graph, error },
            }
        })
    }
}

fn validate_relative_path(relative_path: &Path) -> Result<(), InternalPathValidationError> {
    if relative_path == Path::new(REPLACED) {
        return Ok(());
    }
    let mut components = relative_path.components();
    validate_component(
        components
            .next()
            .ok_or(InternalPathValidationError::EmptyRelativePath)?,
    )?;
    if components.next().is_some() {
        return Err(InternalPathValidationError::RelativePathMultipleComponents);
    }
    Ok(())
}

fn read_dirty_relative_path(
    base_path: &Path,
) -> Result<Option<String>, InternalPathValidationError> {
    let mut file = match File::open(base_path.join(DIRTY_DIRECTORY)) {
        Ok(file) => file,
        Err(error) => {
            return match error.kind() {
                ErrorKind::NotFound => Ok(None),
                _ => Err(error.into()),
            }
        }
    };

    let mut json_string = String::new();
    file.read_to_string(&mut json_string)?;
    let path: RelativePath = serde_json::from_str(&json_string)?;
    validate_relative_path(path.path.as_ref())?;

    Ok(Some(path.path))
}

/// Get relative path as String joined with `"/"` for use with the validation methods.
/// The path is not validated here!
pub(crate) fn get_relative_path(
    work_dir: &Path,
    path: &Path,
) -> Result<String, InternalPathValidationError> {
    let relative = path.strip_prefix(work_dir)?;
    let mut path_str = String::new();
    let mut components = relative.components().map(|component| {
        component
            .as_os_str()
            .to_str()
            .ok_or(InternalPathValidationError::NonUTFCharacters)
    });
    if let Some(first) = components.next() {
        path_str.push_str(first?);
    }
    for component in components {
        path_str.push('/');
        path_str.push_str(component?);
    }
    Ok(path_str)
}

pub(crate) fn ensure_clean_folder(base_path: &Path) -> Result<(), InternalPathValidationError> {
    if base_path.is_dir() {
        match read_dirty_relative_path(base_path) {
            Ok(path) => {
                if let Some(path) = path {
                    let full_path = base_path.join(path);
                    warn!("Found dirty path {}, cleaning...", full_path.display());
                    // a crash can leave the marker after the folder is removed, or before it is made
                    if let Err(error) = fs::remove_dir_all(full_path) {
                        if error.kind() != ErrorKind::NotFound {
                            return Err(error.into());
                        }
                    }
                }
            }
            Err(error) => {
                warn!("Found dirty file with invalid path: {error}, cleaning...")
            }
        }
        let dirty_path = base_path.join(DIRTY_DIRECTORY);

        if dirty_path.is_file() {
            fs::remove_file(dirty_path)?;
        }
    }

    Ok(())
}

/// Mark path as dirty
/// - ensure parent is clean
/// - create dirty file and fsync it
pub(crate) fn mark_dirty(path: &Path) -> Result<PathBuf, InternalPathValidationError> {
    let cleanup_path = path
        .file_name()
        .ok_or(InternalPathValidationError::MissingParent)?
        .to_str()
        .ok_or(InternalPathValidationError::NonUTFCharacters)?
        .to_string();

    let parent = path
        .parent()
        .ok_or(InternalPathValidationError::MissingParent)?;

    ensure_clean_folder(parent)?;
    let dirty_file_path = parent.join(DIRTY_DIRECTORY);
    let mut dirty_file = File::create_new(&dirty_file_path)?;
    dirty_file.write_all(&serde_json::to_vec(&RelativePath { path: cleanup_path })?)?;

    // make sure the dirty path is properly recorded before we proceed!
    dirty_file.sync_all()?;
    Ok(dirty_file_path)
}

/// Creates `dir` and its missing parents under a crash marker; a no-op when `dir` exists.
pub(crate) fn create_dir_all_marked(dir: &Path) -> Result<(), InternalPathValidationError> {
    let mut first_new = dir;
    while let Some(above) = first_new.parent().filter(|above| !above.exists()) {
        first_new = above;
    }
    if !first_new.exists() {
        let dirty_file = mark_dirty(first_new)?;
        if let Err(err) = fs::create_dir_all(dir) {
            if first_new.exists() {
                fs::remove_dir_all(first_new)?;
            }
            fs::remove_file(dirty_file)?;
            return Err(err.into());
        }
        fs::remove_file(dirty_file)?;
    }
    Ok(())
}

impl GraphPaths for ValidGraphFolder {
    fn root(&self) -> &Path {
        self.global_path.root()
    }

    fn relative_data_path(&self) -> Result<String, GraphFolderError> {
        self.global_path.relative_data_path()
    }

    fn relative_graph_path(&self) -> Result<String, GraphFolderError> {
        self.global_path.relative_graph_path()
    }
}

impl ValidGraphPaths for ValidGraphFolder {
    fn local_path(&self) -> &str {
        &self.local_path
    }

    fn graph_folder(&self) -> &impl GraphPaths {
        &self.global_path
    }
}

impl ValidGraphFolder {
    pub fn graph_folder(&self) -> &GraphFolder {
        &self.global_path
    }

    pub(crate) fn as_existing(&self) -> Result<ExistingGraphFolder, PathValidationError> {
        let global_path = self
            .global_path
            .active_version()
            .ok()
            .map(|version| self.global_path.clone().at_version(version));
        if let Some(global_path) = global_path.filter(|folder| folder.has_graph()) {
            Ok(ExistingGraphFolder {
                folder: ValidGraphFolder {
                    global_path,
                    ..self.clone()
                },
            })
        } else {
            Err(PathValidationError::GraphNotExistsError(
                self.local_path.clone(),
            ))
        }
    }
}

#[cfg(test)]
mod tests;
