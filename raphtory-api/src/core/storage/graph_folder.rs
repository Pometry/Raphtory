//! Raphtory container format for managing graph data.
//!
//! Folder structure:
//!
//! GraphFolder
//! ├── raph.json    # Metadata file (json: {path: "data{id}"}) pointing at the active data folder
//! ├── (dirty.json) # Optional, has same format as raph.json; present only during atomic swap of data folders
//! ├── (replaced.json) # Optional, names the version an overwrite kept on disk (see [`Replaced`])
//! └── data{id}/    # DataFolder (incremental id for atomic replacement)
//!     ├── meta.json     # Metadata file (json: {path: "graph{id}", meta: {}}) pointing at the active graph folder
//!     ├── graph{id}/    # Graph data (incremental id for atomic replacement)
//!     └── vectors/      # Vector embeddings (optional)

use crate::{to_millis::ToMillis, GraphType};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    io::{ErrorKind, Read, Seek, Write},
    path::{Path, PathBuf},
    time::SystemTimeError,
};
use tempfile::NamedTempFile;
use walkdir::WalkDir;
use zip::{write::FileOptions, ZipArchive, ZipWriter};

/// Metadata file that stores path to the data folder.
pub const ROOT_RAPH_PATH: &str = "raph.json";
/// Outer most directory containing all data.
pub const DATA_PATH: &str = "data";
pub const DEFAULT_DATA_PATH: &str = "data0";
/// Metadata file that stores path to the graph folder.
pub const GRAPH_META_PATH: &str = "meta.json";
/// Directory that stores graph data.
pub const GRAPH_PATH: &str = "graph";
pub const DEFAULT_GRAPH_PATH: &str = "graph0";
/// Directory that stores vector embeddings of the graph.
pub const VECTORS_PATH: &str = "vectors";
/// Temporary metadata file for atomic replacement.
pub const DIRTY_PATH: &str = "dirty.json";
/// Marker an overwrite that keeps the version it replaced leaves until it is resolved.
pub(crate) const REPLACED_PATH: &str = "replaced.json";

/// Makes a rename or removal inside `dir` durable. Does nothing where a directory cannot be synced.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    if cfg!(unix) {
        match File::open(dir)?.sync_all() {
            Err(error) if cannot_sync(&error) => {}
            synced => synced?,
        }
    }
    Ok(())
}

/// What syncing a directory fails with on a file system that cannot sync one.
fn cannot_sync(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::InvalidInput | ErrorKind::Unsupported
    )
}

fn remove_dir_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Prefix of a data folder being removed: no longer a version, and not named `data*`, which
/// would be read as one.
const REMOVING: &str = "removing";

/// Removes what a removal cut short left in `root`.
fn remove_leftovers(root: &Path) -> io::Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(REMOVING) {
            remove_dir_if_present(&entry.path())?;
        }
    }
    Ok(())
}

/// Removes `data{version}` from `root`, renamed first so that a removal cut short leaves no
/// partial version. What an earlier removal left goes first.
fn remove_version(root: &Path, version: u32) -> io::Result<()> {
    remove_leftovers(root)?;
    let data = Raph::from_version(version).path;
    let removing = root.join(format!("{REMOVING}{version}"));
    match fs::rename(root.join(data), &removing) {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
        Ok(()) => {
            #[cfg(test)]
            if tests::CUT_REMOVAL_SHORT.take() {
                return Err(io::Error::other("removal cut short"));
            }
            remove_dir_if_present(&removing)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Raph {
    /// Points to a `data{id}` folder.
    pub path: String,
}

impl Raph {
    pub fn new(path: impl Into<String>) -> Self {
        let path = path.into();
        assert!(path.starts_with(DATA_PATH));

        Self { path }
    }

    pub fn from_version(version: u32) -> Self {
        Self {
            path: format!("{DATA_PATH}{version}"),
        }
    }

    /// Atomically write this raph file into `raph_path`.
    pub fn write(&self, raph_path: &Path) -> std::io::Result<()> {
        let parent_path = raph_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "raph_path has no parent directory",
            )
        })?;

        let mut tmp_file = NamedTempFile::new_in(parent_path)?;
        serde_json::to_writer(&mut tmp_file, self).map_err(std::io::Error::other)?;
        tmp_file.as_file().sync_all()?;
        tmp_file.persist(raph_path).map_err(io::Error::from)?;
        sync_dir(parent_path)?;

        Ok(())
    }
}

/// The version an overwrite replaced, left on disk with the rest of its graph, and the first
/// version of that overwrite.
/// Neither is assumed to be above the other.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Replaced {
    pub kept: u32,
    pub by: u32,
}

/// What replaced.json holds: the marker and every version the replaced graph had.
#[derive(Serialize, Deserialize, Clone, Debug)]
struct ReplacedRecord {
    kept: u32,
    by: u32,
    whole: Vec<u32>,
}

impl ReplacedRecord {
    fn read(root: &Path) -> Result<Option<Self>, GraphFolderError> {
        match fs::read(root.join(REPLACED_PATH)) {
            Ok(json) => Ok(Some(serde_json::from_slice(&json)?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Atomically write this record into the graph folder at `root`.
    fn write(&self, root: &Path) -> io::Result<()> {
        let mut tmp_file = NamedTempFile::new_in(root)?;
        serde_json::to_writer(&mut tmp_file, self).map_err(io::Error::other)?;
        tmp_file.as_file().sync_all()?;
        tmp_file
            .persist(root.join(REPLACED_PATH))
            .map_err(io::Error::from)?;
        sync_dir(root)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Metadata {
    pub path: String,
    pub meta: GraphMetadata,

    /// The version of the source graph this graph was derived from.
    pub src_version: Option<u32>,

    /// The event id of the source graph this graph was derived from.
    pub src_event_id: Option<u64>,
}

#[derive(PartialEq, Serialize, Deserialize, Debug)]
pub struct GraphMetadata {
    pub node_count: usize,
    pub edge_count: usize,
    pub graph_type: GraphType,
    pub is_diskgraph: bool,
}

impl Metadata {
    /// Atomically write this metadata into the file at `meta_path`.
    pub fn write(&self, meta_path: &Path) -> std::io::Result<()> {
        let parent_path = meta_path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "meta_path has no parent directory",
            )
        })?;

        let mut tmp_file = NamedTempFile::new_in(parent_path)?;
        serde_json::to_writer(&mut tmp_file, self).map_err(std::io::Error::other)?;
        tmp_file.as_file().sync_all()?;
        tmp_file.persist(meta_path).map_err(io::Error::from)?;

        Ok(())
    }
}

/// Errors returned by the graph folder path operations (the `GraphPaths` trait and its helpers)
#[derive(thiserror::Error, Debug)]
pub enum GraphFolderError {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Serde(#[from] serde_json::Error),

    #[error("zip operation failed: {0}")]
    Zip(#[from] zip::result::ZipError),

    #[error("Path {0} is not a valid relative data path")]
    InvalidRelativePath(String),

    #[error("Path {0} is not a valid graph path")]
    InvalidGraphPath(PathBuf),

    #[error("Not a zip archive")]
    NotAZip,

    #[error("Cannot write graph into non empty folder {0}")]
    NonEmptyGraphFolder(PathBuf),

    #[error("Graph folder is not initialised for writing")]
    NoWriteInProgress,

    #[error("Cannot swap zipped graph data")]
    ZippedGraphCannotBeSwapped,

    #[error("IO operation failed: {0}")]
    IOErrorMsg(String),

    #[error("System time error: {0}")]
    SystemTimeError(#[from] SystemTimeError),

    #[error("Graph path in metadata changed from {recorded:?} to {actual:?}")]
    GraphPathChanged { recorded: String, actual: String },

    #[error("version {0} does not exist")]
    VersionNotFound(u32),

    #[error("version {0} is being modified and not available")]
    VersionInProgress(u32),

    #[error("version {0} was replaced by an overwrite")]
    VersionReplaced(u32),
}

/// Parses and validates a path pointer of the form `{prefix}{version}`.
/// Returns the version number if successful.
pub fn parse_path_pointer(relative_path: &str, prefix: &str) -> Result<u32, GraphFolderError> {
    relative_path
        .strip_prefix(prefix) // should have the prefix
        .and_then(|version| version.parse::<u32>().ok()) // the remainder should be the version number
        .ok_or_else(|| GraphFolderError::InvalidRelativePath(relative_path.to_string()))
}

fn read_path_from_file(mut file: impl Read, prefix: &str) -> Result<String, GraphFolderError> {
    let mut value = String::new();
    file.read_to_string(&mut value)?;
    let path: RelativePath = serde_json::from_str(&value)?;
    parse_path_pointer(&path.path, prefix)?;
    Ok(path.path)
}

pub fn read_path_pointer(
    base_path: &Path,
    file_name: &str,
    prefix: &str,
) -> Result<Option<String>, GraphFolderError> {
    let file = match File::open(base_path.join(file_name)) {
        Ok(file) => file,
        Err(error) => {
            return match error.kind() {
                ErrorKind::NotFound => Ok(None),
                _ => Err(error.into()),
            }
        }
    };
    let path = read_path_from_file(file, prefix)?;
    Ok(Some(path))
}

/// Allocate the next `{prefix}{id}` directory name under `base_path`.
pub fn make_path_pointer(base_path: &Path, prefix: &str) -> Result<String, GraphFolderError> {
    let mut max_version = None::<u32>;

    // Find the highest existing version and increment it to get the next version.
    for entry in fs::read_dir(base_path)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }

        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };

        let Ok(version) = parse_path_pointer(name, prefix) else {
            continue;
        };

        max_version = Some(max_version.unwrap_or(version).max(version));
    }

    let version = match max_version {
        Some(max) => max
            .checked_add(1)
            .ok_or_else(|| GraphFolderError::InvalidRelativePath(format!("{prefix}{max}")))?,
        None => 0,
    };

    Ok(format!("{prefix}{version}"))
}

pub fn read_or_default_path_pointer(
    base_path: &Path,
    file_name: &str,
    prefix: &str,
) -> Result<String, GraphFolderError> {
    let default = format!("{prefix}0");
    Ok(read_path_pointer(base_path, file_name, prefix)?.unwrap_or(default))
}

/// Parse the `data{id}` version from a path to a `graph{id}` directory.
pub fn version(graph_path: impl AsRef<Path>) -> Result<u32, GraphFolderError> {
    let graph_path = graph_path.as_ref();
    let data_path = graph_path
        .parent()
        .ok_or_else(|| GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()))?;

    let data_name = data_path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()))?;

    Ok(parse_path_pointer(data_name, DATA_PATH)?)
}

/// Return the source version of the graph at the given `graph{id}` path.
pub fn src_version(graph_path: impl AsRef<Path>) -> Result<Option<u32>, GraphFolderError> {
    let graph_path = graph_path.as_ref();
    let data_path = graph_path
        .parent()
        .ok_or_else(|| GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()))?;

    // Read the source version from the graph's meta file.
    let graph_meta_path = data_path.join(GRAPH_META_PATH);
    let mut file = File::open(graph_meta_path)?;
    let mut json = String::new();
    file.read_to_string(&mut json)?;

    let graph_meta: Metadata = serde_json::from_str(&json)?;

    Ok(graph_meta.src_version)
}

pub fn get_zip_data_path<R: Read + Seek>(
    zip: &mut ZipArchive<R>,
) -> Result<String, GraphFolderError> {
    let file = zip.by_name(ROOT_RAPH_PATH)?;
    read_path_from_file(file, DATA_PATH)
}

pub fn get_zip_graph_path<R: Read + Seek>(
    zip: &mut ZipArchive<R>,
) -> Result<String, GraphFolderError> {
    let mut path = get_zip_data_path(zip)?;
    let graph_path = get_zip_graph_path_name(zip, path.clone())?;
    path.push('/');
    path.push_str(&graph_path);
    Ok(path)
}

pub fn get_zip_graph_path_name<R: Read + Seek>(
    zip: &mut ZipArchive<R>,
    mut data_path: String,
) -> Result<String, GraphFolderError> {
    data_path.push('/');
    data_path.push_str(GRAPH_META_PATH);
    let graph_path = read_path_from_file(zip.by_name(&data_path)?, GRAPH_PATH)?;
    Ok(graph_path)
}

pub fn read_zip_graph_meta<R: Read + Seek>(
    zip: &mut ZipArchive<R>,
) -> Result<Metadata, GraphFolderError> {
    let path = get_zip_meta_path(zip)?;
    Ok(serde_json::from_reader(zip.by_name(&path)?)?)
}

pub fn get_zip_meta_path<R: Read + Seek>(
    zip: &mut ZipArchive<R>,
) -> Result<String, GraphFolderError> {
    let mut path = get_zip_data_path(zip)?;
    path.push('/');
    path.push_str(GRAPH_META_PATH);
    Ok(path)
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RelativePath {
    pub path: String,
}

pub trait GraphPaths {
    fn root(&self) -> &Path;

    fn root_raph_path(&self) -> PathBuf {
        self.root().join(ROOT_RAPH_PATH)
    }

    fn data_path(&self) -> Result<DataFolder, GraphFolderError> {
        Ok(DataFolder {
            path: self.root().join(self.relative_data_path()?),
        })
    }

    fn vectors_path(&self) -> Result<PathBuf, GraphFolderError> {
        let mut path = self.data_path()?.path;
        path.push(VECTORS_PATH);
        Ok(path)
    }

    fn graph_path(&self) -> Result<PathBuf, GraphFolderError> {
        let mut path = self.data_path()?.path;
        path.push(self.relative_graph_path()?);
        Ok(path)
    }

    fn graph_meta_path(&self) -> Result<PathBuf, GraphFolderError> {
        let mut path = self.data_path()?.path;
        path.push(GRAPH_META_PATH);
        Ok(path)
    }

    fn relative_data_path(&self) -> Result<String, GraphFolderError> {
        let path = if self.is_zip() {
            let mut zip = self.read_zip()?;
            get_zip_data_path(&mut zip)?
        } else {
            read_or_default_path_pointer(self.root(), ROOT_RAPH_PATH, DATA_PATH)?
        };
        Ok(path)
    }

    fn relative_graph_path(&self) -> Result<String, GraphFolderError> {
        if self.is_zip() {
            let data_path = self.relative_data_path()?;
            let mut zip = self.read_zip()?;
            get_zip_graph_path_name(&mut zip, data_path)
        } else {
            let data_path = self.data_path()?;
            read_or_default_path_pointer(data_path.as_ref(), GRAPH_META_PATH, GRAPH_PATH)
        }
    }

    fn is_zip(&self) -> bool {
        self.root().is_file()
    }

    fn read_zip(&self) -> Result<ZipArchive<File>, GraphFolderError> {
        if self.is_zip() {
            let file = File::open(self.root())?;
            let archive = ZipArchive::new(file)?;
            Ok(archive)
        } else {
            Err(GraphFolderError::NotAZip)
        }
    }

    fn read_graph_meta(&self) -> Result<Metadata, GraphFolderError> {
        if self.is_zip() {
            // At the pinned version's data path, not the one the zip points to now.
            let path = format!("{}/{GRAPH_META_PATH}", self.relative_data_path()?);
            let mut json = String::new();
            self.read_zip()?.by_name(&path)?.read_to_string(&mut json)?;
            return Ok(serde_json::from_str(&json)?);
        }
        let mut json = String::new();
        File::open(self.graph_meta_path()?)?.read_to_string(&mut json)?;
        Ok(serde_json::from_str(&json)?)
    }

    fn write_graph_meta(&self, graph_meta: Metadata) -> Result<(), GraphFolderError> {
        graph_meta.write(self.graph_meta_path()?.as_ref())?;
        Ok(())
    }

    /// Returns true if folder is occupied by a graph.
    fn has_graph(&self) -> bool {
        self.graph_meta_path().is_ok_and(|path| path.is_file())
    }

    /// Initialise data directories and metadata files in this path.
    fn init(&self) -> Result<(), GraphFolderError> {
        if self.root().is_dir() {
            let non_empty = self.root().read_dir()?.next().is_some();
            if non_empty {
                return Err(GraphFolderError::NonEmptyGraphFolder(self.root().into()));
            }
        } else {
            fs::create_dir_all(self.root())?
        }

        // Create the data folder and have the root raph file point to it.
        let raph_path = self.root_raph_path();
        let data_path = self.relative_data_path()?;
        fs::create_dir(self.root().join(&data_path))?;
        Raph::new(data_path).write(&raph_path)?;

        // Create the graph folder inside the data folder.
        let graph_path = self.graph_path()?;
        fs::create_dir(&graph_path)?;

        Ok(())
    }

    fn created(&self) -> Result<i64, GraphFolderError> {
        Ok(self.root_raph_path().metadata()?.created()?.to_millis()?)
    }

    fn last_updated(&self) -> Result<i64, GraphFolderError> {
        Ok(fs::metadata(self.graph_meta_path()?)?
            .modified()?
            .to_millis()?)
    }

    fn last_opened(&self) -> Result<i64, GraphFolderError> {
        Ok(fs::metadata(self.graph_meta_path()?)?
            .accessed()?
            .to_millis()?)
    }

    /// Version number of the active graph in the graph folder.
    fn active_version(&self) -> Result<u32, GraphFolderError> {
        parse_path_pointer(&self.relative_data_path()?, DATA_PATH)
    }

    /// All versions available for this graph, excluding any versions that are being modified.
    fn all_versions(&self) -> Result<Vec<u32>, GraphFolderError> {
        let mut versions = BTreeSet::new();

        if self.is_zip() {
            let mut zip = self.read_zip()?;

            for i in 0..zip.len() {
                let file = zip.by_index(i)?;
                let Some(path) = file.enclosed_name() else {
                    continue;
                };

                let Some(data_dir) = path.iter().next().and_then(|s| s.to_str()) else {
                    continue;
                };

                if let Ok(version) = parse_path_pointer(data_dir, DATA_PATH) {
                    versions.insert(version);
                }
            }

            let dirty_path = match zip.by_name(DIRTY_PATH) {
                Ok(file) => Some(read_path_from_file(file, DATA_PATH)?),
                Err(_) => None,
            };

            // Versions in dirty are in-progress and not available.
            if let Some(dirty_path) = dirty_path {
                let dirty_version = parse_path_pointer(&dirty_path, DATA_PATH)?;
                versions.remove(&dirty_version);
            }
        } else {
            for entry in fs::read_dir(self.root())? {
                let entry = entry?;

                if !entry.file_type()?.is_dir() {
                    continue;
                }

                if let Some(Ok(version)) = entry
                    .file_name()
                    .to_str()
                    .map(|name| parse_path_pointer(name, DATA_PATH))
                {
                    versions.insert(version);
                }
            }

            // Versions in dirty are in-progress and not available.
            if let Some(dirty_path) = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)? {
                let dirty_version = parse_path_pointer(&dirty_path, DATA_PATH)?;
                versions.remove(&dirty_version);
            }
        }

        Ok(versions.into_iter().collect())
    }

    /// Set the active version of this graph folder to `version`.
    fn set_active_version(&self, version: u32) -> Result<(), GraphFolderError> {
        if self.is_zip() {
            return Err(GraphFolderError::ZippedGraphCannotBeSwapped);
        }
        self.check_not_replaced(version)?;
        self.check_version(version)?;
        Raph::from_version(version).write(&self.root().join(ROOT_RAPH_PATH))?;
        Ok(())
    }

    /// The marker of an overwrite that kept the version it replaced, if one is unresolved.
    fn replaced(&self) -> Result<Option<Replaced>, GraphFolderError> {
        if self.is_zip() {
            return Ok(None);
        }
        match fs::read(self.root().join(REPLACED_PATH)) {
            Ok(json) => Ok(Some(serde_json::from_slice(&json)?)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Fails if `version` is the one an unresolved overwrite kept: it cannot be made active.
    fn check_not_replaced(&self, version: u32) -> Result<(), GraphFolderError> {
        match self.replaced()? {
            Some(replaced) if replaced.kept == version => {
                Err(GraphFolderError::VersionReplaced(version))
            }
            _ => Ok(()),
        }
    }

    /// Fails unless `version` is a finished version of this graph.
    fn check_version(&self, version: u32) -> Result<(), GraphFolderError> {
        if let Some(dirty_path) = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)? {
            let dirty_version = parse_path_pointer(&dirty_path, DATA_PATH)?;
            if version == dirty_version {
                return Err(GraphFolderError::VersionInProgress(version));
            }
        }

        if !self.all_versions()?.contains(&version) {
            return Err(GraphFolderError::VersionNotFound(version));
        }
        Ok(())
    }
}

impl<P: AsRef<Path> + ?Sized> GraphPaths for P {
    fn root(&self) -> &Path {
        self.as_ref()
    }
}

#[derive(Clone, Debug, PartialOrd, PartialEq, Ord, Eq)]
pub struct GraphFolder {
    root: PathBuf,
    pub write_as_zip_format: bool,
    /// Pins every data path to data{version}; None follows raph.json.
    version: Option<u32>,
}

impl GraphPaths for GraphFolder {
    fn root(&self) -> &Path {
        &self.root
    }

    fn relative_data_path(&self) -> Result<String, GraphFolderError> {
        match self.version {
            Some(version) => Ok(Raph::from_version(version).path),
            None => self.root.relative_data_path(),
        }
    }
}

impl GraphFolder {
    pub fn at_version(self, version: u32) -> Self {
        Self {
            version: Some(version),
            ..self
        }
    }

    pub fn version(&self) -> Option<u32> {
        self.version
    }

    pub fn new_as_zip(path: impl AsRef<Path>) -> Self {
        let folder: GraphFolder = path.into();
        Self {
            write_as_zip_format: true,
            ..folder
        }
    }

    /// Create a [`GraphFolder`] from a path to a `graph{id}` directory.
    pub fn from_graph_path(graph_path: impl AsRef<Path>) -> Result<Self, GraphFolderError> {
        // Layout is GraphFolder/data{id}/graph{id}, so root is the grandparent of `graph_path`.
        let graph_path = graph_path.as_ref();
        let root = graph_path
            .parent()
            .and_then(|data_path| data_path.parent())
            .ok_or_else(|| GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()))?;

        // Ensure `raph` exists and contains a valid pointer to a 'data{id}' dir.
        if read_path_pointer(root, ROOT_RAPH_PATH, DATA_PATH)?.is_none() {
            return Err(GraphFolderError::InvalidGraphPath(graph_path.to_path_buf()));
        }

        Ok(Self {
            root: root.to_path_buf(),
            write_as_zip_format: false,
            version: None,
        })
    }

    /// Reserve a folder and prepare it for storing a graph.
    ///
    /// Returns an error if the folder contains data OR if the folder is to be encoded as zip.
    pub fn init_write(self) -> Result<WriteableGraphFolder, GraphFolderError> {
        if self.write_as_zip_format {
            return Err(GraphFolderError::ZippedGraphCannotBeSwapped);
        }

        self.ensure_clean_root_dir()?;

        // Create a new data folder and point the dirty file to it.
        let dirty_path = self.root.join(DIRTY_PATH);
        let data_path = self.relative_data_path()?;
        Raph::new(&data_path).write(&dirty_path)?;
        fs::create_dir_all(self.root.join(&data_path))?;

        Ok(WriteableGraphFolder { path: self.root })
    }

    /// Prepare a new data folder for an atomic swap via a `dirty` file.
    ///
    /// Fails if the folder is to be encoded as zip. If a prior swap was interrupted
    /// (`dirty` already exists), its data folder is cleared and reused.
    pub fn init_swap(self) -> Result<WriteableGraphFolder, GraphFolderError> {
        if self.write_as_zip_format {
            return Err(GraphFolderError::ZippedGraphCannotBeSwapped);
        }

        let old_swap = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)?;
        fs::create_dir_all(self.root())?;
        remove_leftovers(self.root())?;

        let swap_path = match old_swap {
            Some(relative_path) => {
                // There was a prior swap, clear data folder and reuse.
                let swap_path = self.root.join(relative_path);

                if swap_path.exists() {
                    fs::remove_dir_all(&swap_path)?;
                }

                swap_path
            }
            None => {
                // Prepare a new data folder with an incremented id for the swap.
                let new_relative_data_path = make_path_pointer(self.root(), DATA_PATH)?;

                // Point the dirty file to the new data folder.
                Raph::new(new_relative_data_path.clone()).write(&self.root.join(DIRTY_PATH))?;

                self.root.join(new_relative_data_path)
            }
        };

        fs::create_dir_all(swap_path)?;

        Ok(WriteableGraphFolder { path: self.root })
    }

    /// Makes the next [`init_swap`](Self::init_swap) write `data{version}`, which must not exist.
    /// An interrupted swap's folder is removed, as `init_swap` would clear it.
    pub fn swap_at(&self, version: u32) -> Result<(), GraphFolderError> {
        if let Some(interrupted) = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)? {
            let interrupted = self.root.join(interrupted);
            if interrupted.exists() {
                fs::remove_dir_all(interrupted)?;
            }
        }
        let data_path = self.root.join(Raph::from_version(version).path);
        if data_path.exists() {
            return Err(GraphFolderError::NonEmptyGraphFolder(data_path));
        }
        Raph::from_version(version).write(&self.root.join(DIRTY_PATH))?;
        Ok(())
    }

    /// Removes selected finished versions, excluding the active one. The caller must
    /// exclude concurrent writes and resolve any outstanding overwrite marker first.
    pub fn remove_inactive_versions(
        &self,
        remove: impl Fn(u32) -> bool,
    ) -> Result<(), GraphFolderError> {
        let active = self.root.active_version()?;
        for version in self.root.all_versions()? {
            if version != active && remove(version) {
                remove_version(&self.root, version)?;
            }
        }
        Ok(())
    }

    /// Resolves the overwrite that kept `kept`: serves `active`, then removes the finished versions
    /// `remove` picks from the list it is given, never `active`, and the marker last. Returns
    /// false, changing nothing, unless the marker names `kept`. Safe to repeat after a crash.
    /// A write left by a crash is cleared, so no write may run meanwhile.
    pub fn resolve_replaced(
        &self,
        kept: u32,
        active: u32,
        remove: impl Fn(&[u32]) -> Vec<u32>,
    ) -> Result<bool, GraphFolderError> {
        if self.replaced()?.map(|replaced| replaced.kept) != Some(kept) {
            return Ok(false);
        }
        if let Some(dirty) = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)? {
            remove_dir_if_present(&self.root.join(dirty))?;
            fs::remove_file(self.root.join(DIRTY_PATH))?;
        }
        if self.root.active_version()? != active {
            if !self.root.join(Raph::from_version(active).path).is_dir() {
                return Err(GraphFolderError::VersionNotFound(active));
            }
            Raph::from_version(active).write(&self.root_raph_path())?;
        }
        let listed = self.root.all_versions()?;
        for version in remove(&listed) {
            if version != active {
                remove_version(&self.root, version)?;
            }
        }
        fs::remove_file(self.root.join(REPLACED_PATH))?;
        sync_dir(&self.root)?;
        Ok(true)
    }

    /// Clears the folder of any contents.
    pub fn clear(&self) -> Result<(), GraphFolderError> {
        if self.is_zip() {
            return Err(GraphFolderError::IOErrorMsg(
                "Cannot clear a zip folder".to_string(),
            ));
        }

        fs::remove_dir_all(&self.root)?;
        fs::create_dir_all(&self.root)?;

        Ok(())
    }

    fn ensure_clean_root_dir(&self) -> Result<(), GraphFolderError> {
        if self.root.exists() {
            let non_empty = self.root.read_dir()?.next().is_some();
            if non_empty {
                return Err(GraphFolderError::NonEmptyGraphFolder(self.root.clone()));
            }
        } else {
            fs::create_dir(&self.root)?
        }

        Ok(())
    }

    pub fn is_disk_graph(&self) -> Result<bool, GraphFolderError> {
        Ok(self.read_graph_meta()?.meta.is_diskgraph)
    }

    /// Creates a zip file from the folder.
    pub fn zip_from_folder<W: Write + Seek>(&self, mut writer: W) -> Result<(), GraphFolderError> {
        if self.is_zip() {
            let mut reader = File::open(&self.root)?;
            io::copy(&mut reader, &mut writer)?;
        } else {
            let mut zip = ZipWriter::new(writer);
            for entry in WalkDir::new(&self.root).into_iter().filter_map(Result::ok) {
                let path = entry.path();
                let rel_path = path.strip_prefix(&self.root).map_err(|e| {
                    GraphFolderError::IOErrorMsg(format!("Failed to strip prefix from path: {}", e))
                })?;

                let zip_entry_name = rel_path
                    .components()
                    .map(|name| name.as_os_str().to_string_lossy())
                    .join("/");

                if path.is_file() {
                    zip.start_file::<_, ()>(zip_entry_name, FileOptions::default())?;

                    let mut file = File::open(path)?;
                    std::io::copy(&mut file, &mut zip)?;
                } else if path.is_dir() && !zip_entry_name.is_empty() {
                    // Add empty directories to the zip
                    zip.add_directory::<_, ()>(zip_entry_name, FileOptions::default())?;
                }
            }

            zip.finish()?;
        }
        Ok(())
    }

    pub fn unzip_to_folder<R: Read + Seek>(&self, reader: R) -> Result<(), GraphFolderError> {
        self.ensure_clean_root_dir()?;
        let mut archive = ZipArchive::new(reader)?;
        archive.extract(self.root())?;
        Ok(())
    }
}

#[must_use]
#[derive(Debug, Clone, PartialOrd, PartialEq, Ord, Eq)]
pub struct WriteableGraphFolder {
    path: PathBuf,
}

impl GraphPaths for WriteableGraphFolder {
    fn root(&self) -> &Path {
        &self.path
    }

    fn relative_data_path(&self) -> Result<String, GraphFolderError> {
        let path = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)?
            .ok_or(GraphFolderError::NoWriteInProgress)?;
        Ok(path)
    }

    fn relative_graph_path(&self) -> Result<String, GraphFolderError> {
        let path =
            read_or_default_path_pointer(self.data_path()?.as_ref(), GRAPH_META_PATH, GRAPH_PATH)?;
        Ok(path)
    }

    fn init(&self) -> Result<(), GraphFolderError> {
        Ok(())
    }
}

impl WriteableGraphFolder {
    /// Finalise an in-progress write by atomically renaming the `dirty` file to `raph`.
    /// Removes every other `data{id}` folder (all earlier versions) if `cleanup_old` is true.
    ///
    /// Returns an error if there is no write in progress.
    pub fn finish(self, cleanup_old: bool) -> Result<GraphFolder, GraphFolderError> {
        fs::rename(
            self.root().join(DIRTY_PATH),
            self.root().join(ROOT_RAPH_PATH),
        )?;
        sync_dir(self.root())?;

        if cleanup_old {
            GraphFolder::from(self.root()).remove_inactive_versions(|_| true)?;
        }

        Ok(GraphFolder {
            root: self.path,
            write_as_zip_format: false,
            version: None,
        })
    }

    /// [`finish(true)`](Self::finish), except that every version the graph has stays, under a
    /// [`Replaced`] marker written before the pointer moves, until
    /// [`GraphFolder::resolve_replaced`]. A marker that already names `kept` keeps its `by`, and
    /// only the versions written since that marker are removed.
    pub fn finish_keeping(self, kept: u32) -> Result<GraphFolder, GraphFolderError> {
        // A writeable folder's data path is the one being written.
        let new = self.active_version()?;
        if new == kept || !self.root().join(Raph::from_version(kept).path).is_dir() {
            return self.finish(true);
        }
        let previous = ReplacedRecord::read(self.root())?;
        let (by, whole) = match &previous {
            Some(replaced) if replaced.kept == kept => (replaced.by, replaced.whole.clone()),
            _ => (new, self.root().all_versions()?),
        };
        let record = ReplacedRecord { kept, by, whole };
        record.write(self.root())?;
        let moved = fs::rename(
            self.root().join(DIRTY_PATH),
            self.root().join(ROOT_RAPH_PATH),
        );
        if let Err(error) = moved {
            // The pointer did not move: the marker goes back to what it was.
            let _ = match previous {
                Some(previous) => previous.write(self.root()),
                None => fs::remove_file(self.root().join(REPLACED_PATH)),
            };
            return Err(error.into());
        }
        sync_dir(self.root())?;

        let root = self.root();
        for version in root.all_versions()? {
            if version != new && !record.whole.contains(&version) {
                remove_version(root, version)?;
            }
        }

        Ok(GraphFolder {
            root: self.path,
            write_as_zip_format: false,
            version: None,
        })
    }

    /// Finalise an in-progress swap without updating the `raph` pointer.
    /// The new `data{id}` folder remains on disk.
    pub fn finish_inactive(self) -> Result<GraphFolder, GraphFolderError> {
        let dirty_path = self.root().join(DIRTY_PATH);

        if !dirty_path.exists() {
            return Err(GraphFolderError::NoWriteInProgress);
        }

        fs::remove_file(dirty_path)?;
        sync_dir(self.root())?;

        Ok(GraphFolder {
            root: self.path,
            write_as_zip_format: false,
            version: None,
        })
    }

    /// Abandon the current write by removing the data folder and the `dirty` file.
    ///
    /// The `raph` file is unchanged and points to the previous data folder.
    pub fn discard(self) -> Result<(), GraphFolderError> {
        let data_path = self.data_path()?;
        let dirty_path = self.root().join(DIRTY_PATH);

        std::fs::remove_dir_all(data_path)?;
        std::fs::remove_file(dirty_path)?;

        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct DataFolder {
    path: PathBuf,
}

impl AsRef<Path> for DataFolder {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl DataFolder {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn write_graph_meta(&self, graph_meta: Metadata) -> Result<(), GraphFolderError> {
        graph_meta.write(&self.graph_meta_path())?;
        Ok(())
    }

    /// Refresh the node/edge counts recorded in the metadata file.
    pub fn refresh_metadata(
        &self,
        graph_path: &str,
        node_count: usize,
        edge_count: usize,
    ) -> Result<(), GraphFolderError> {
        // nothing to refresh if there is no metadata file yet
        if !self.graph_meta_path().exists() {
            return Ok(());
        }

        // preserve the existing graph type; a corrupt metadata file surfaces as an error here
        let existing = self.read_graph_meta()?;

        // the graph data directory must not change between updates
        let recorded_graph_path = self.relative_graph_path()?;
        if recorded_graph_path != graph_path {
            return Err(GraphFolderError::GraphPathChanged {
                recorded: recorded_graph_path,
                actual: graph_path.to_string(),
            });
        }

        self.write_graph_meta(Metadata {
            path: graph_path.to_string(),
            meta: GraphMetadata {
                node_count,
                edge_count,
                graph_type: existing.meta.graph_type,
                is_diskgraph: existing.meta.is_diskgraph,
            },
            src_version: existing.src_version,
            src_event_id: existing.src_event_id,
        })?;

        Ok(())
    }

    pub fn read_graph_meta(&self) -> Result<Metadata, GraphFolderError> {
        let mut json = String::new();
        let mut file = File::open(self.graph_meta_path())?;
        file.read_to_string(&mut json)?;
        let graph_meta: Metadata = serde_json::from_str(&json)?;

        Ok(graph_meta)
    }

    /// Atomically point the metadata file at the graph data described by `graph_meta`, removing the
    /// previously-referenced graph directory if the path changed.
    ///
    /// NOTE: this does NOT encode the graph data itself. The caller must have already written the
    /// graph data into the directory in `graph_meta.path` (see `replace_graph_in_folder` in `raphtory`)
    pub fn replace_graph_path(&self, graph_meta: Metadata) -> Result<(), GraphFolderError> {
        let old_relative_graph_path = self.relative_graph_path()?;
        let path_changed = graph_meta.path != old_relative_graph_path;

        self.write_graph_meta(graph_meta)?;

        if path_changed {
            fs::remove_dir_all(self.as_ref().join(&old_relative_graph_path))?;
        }

        Ok(())
    }

    pub fn vectors_path(&self) -> PathBuf {
        self.path.join(VECTORS_PATH)
    }

    pub fn graph_meta_path(&self) -> PathBuf {
        self.path.join(GRAPH_META_PATH)
    }

    pub fn relative_graph_path(&self) -> Result<String, GraphFolderError> {
        let relative = read_or_default_path_pointer(&self.path, GRAPH_META_PATH, GRAPH_PATH)?;
        Ok(relative)
    }

    pub fn graph_path(&self) -> Result<PathBuf, GraphFolderError> {
        Ok(self.path.join(self.relative_graph_path()?))
    }

    fn ensure_clean_root_dir(&self) -> Result<(), GraphFolderError> {
        if self.as_ref().exists() {
            let non_empty = self.as_ref().read_dir()?.next().is_some();
            if non_empty {
                return Err(GraphFolderError::NonEmptyGraphFolder(
                    self.as_ref().to_path_buf(),
                ));
            }
        } else {
            fs::create_dir_all(self)?
        }
        Ok(())
    }

    /// Moves `source` here by renaming it, so both must be on the same filesystem. This folder
    /// must be empty or missing.
    pub fn move_from(&self, source: &DataFolder) -> Result<(), GraphFolderError> {
        self.ensure_clean_root_dir()?;
        fs::remove_dir(self)?;
        fs::rename(source, self)?;
        Ok(())
    }

    /// Copies the files of `source` here byte for byte, all but its vector index.
    pub fn copy_from(&self, source: &DataFolder) -> Result<(), GraphFolderError> {
        self.copy_contents(source, false)
    }

    /// Stages a move without touching the source. The vector index moves with the graph.
    pub fn copy_for_move(&self, source: &DataFolder) -> Result<(), GraphFolderError> {
        self.copy_contents(source, true)
    }

    fn copy_contents(
        &self,
        source: &DataFolder,
        include_vectors: bool,
    ) -> Result<(), GraphFolderError> {
        self.ensure_clean_root_dir()?;
        for entry in fs::read_dir(source)? {
            let name = entry?.file_name();
            if include_vectors || name != VECTORS_PATH {
                copy_files(&source.path.join(&name), &self.path.join(&name))?;
            }
        }
        Ok(())
    }

    /// Extracts a zip file to the folder.
    pub fn unzip_to_folder<R: Read + Seek>(&self, reader: R) -> Result<(), GraphFolderError> {
        self.ensure_clean_root_dir()?;

        let mut zip = ZipArchive::new(reader)?;
        let data_dir = get_zip_data_path(&mut zip)?;

        for i in 0..zip.len() {
            let mut file = zip.by_index(i)?;
            let zip_entry_name = match file.enclosed_name() {
                Some(name) => name,
                None => continue,
            };
            if let Ok(inner_path) = zip_entry_name.strip_prefix(&data_dir) {
                let out_path = self.as_ref().join(inner_path);
                if file.is_dir() {
                    std::fs::create_dir_all(&out_path)?;
                } else {
                    // Create any parent directories
                    if let Some(parent) = out_path.parent() {
                        std::fs::create_dir_all(parent)?;
                    }

                    let mut out_file = std::fs::File::create(&out_path)?;
                    std::io::copy(&mut file, &mut out_file)?;
                }
            }
        }

        Ok(())
    }
}

/// Copies the file or folder at `from` to `to`, which must not exist.
fn copy_files(from: &Path, to: &Path) -> io::Result<()> {
    if !from.is_dir() {
        return fs::copy(from, to).map(|_| ());
    }
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let name = entry?.file_name();
        copy_files(&from.join(&name), &to.join(&name))?;
    }
    Ok(())
}

impl<P: AsRef<Path>> From<P> for GraphFolder {
    fn from(value: P) -> Self {
        let path: &Path = value.as_ref();
        Self {
            root: path.to_path_buf(),
            write_as_zip_format: false,
            version: None,
        }
    }
}

impl From<&GraphFolder> for GraphFolder {
    fn from(value: &GraphFolder) -> Self {
        value.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use tempfile::TempDir;

    thread_local! {
        /// Set to make the next removal on this thread fail once its folder is renamed: no
        /// file permission can do that for every user, root included.
        pub(super) static CUT_REMOVAL_SHORT: Cell<bool> = const { Cell::new(false) };
    }

    /// A graph folder with empty finished `versions`, the last one active.
    fn folder_with(versions: &[u32]) -> (TempDir, GraphFolder) {
        let dir = tempfile::tempdir().unwrap();
        for version in versions {
            fs::create_dir(dir.path().join(Raph::from_version(*version).path)).unwrap();
        }
        let active = Raph::from_version(*versions.last().unwrap());
        active.write(&dir.path().join(ROOT_RAPH_PATH)).unwrap();
        let folder = GraphFolder::from(dir.path());
        (dir, folder)
    }

    fn swap(folder: &GraphFolder, version: u32) -> WriteableGraphFolder {
        folder.swap_at(version).unwrap();
        folder.clone().init_swap().unwrap()
    }

    fn state(folder: &GraphFolder) -> (u32, Vec<u32>, Option<Replaced>) {
        let root = folder.root();
        (
            root.active_version().unwrap(),
            root.all_versions().unwrap(),
            root.replaced().unwrap(),
        )
    }

    fn marker(kept: u32, by: u32) -> Option<Replaced> {
        Some(Replaced { kept, by })
    }

    #[test]
    fn finish_keeping_puts_the_marker_back_when_the_pointer_does_not_move() {
        let (_dir, folder) = folder_with(&[0, 1]);
        let writing = swap(&folder, 3);
        // A directory in place of raph.json makes the pointer move fail.
        fs::remove_file(folder.root_raph_path()).unwrap();
        fs::create_dir(folder.root_raph_path()).unwrap();

        assert!(writing.finish_keeping(1).is_err());
        assert_eq!(folder.root().replaced().unwrap(), None);
        assert!(folder.root().join(DIRTY_PATH).is_file());
        assert_eq!(folder.root().all_versions().unwrap(), [0, 1]);
    }

    #[test]
    fn finish_keeping_leaves_an_earlier_marker_when_the_pointer_does_not_move() {
        let (_dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish_keeping(1).unwrap();
        let writing = swap(&folder, 4);
        fs::remove_file(folder.root_raph_path()).unwrap();
        fs::create_dir(folder.root_raph_path()).unwrap();

        assert!(writing.finish_keeping(1).is_err());
        assert_eq!(folder.root().replaced().unwrap(), marker(1, 3));
    }

    #[test]
    fn finish_keeping_keeps_by_for_the_same_kept_and_rewrites_it_for_another() {
        let (_dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish_keeping(1).unwrap();
        assert_eq!(state(&folder), (3, vec![0, 1, 3], marker(1, 3)));

        swap(&folder, 4).finish_keeping(1).unwrap();
        assert_eq!(state(&folder), (4, vec![0, 1, 4], marker(1, 3)));

        swap(&folder, 5).finish_keeping(4).unwrap();
        assert_eq!(state(&folder), (5, vec![0, 1, 4, 5], marker(4, 5)));
    }

    #[test]
    fn finish_keeping_again_removes_only_what_was_written_since_the_marker() {
        let (_dir, folder) = overwritten_and_staged();
        swap(&folder, 5).finish_keeping(1).unwrap();
        assert_eq!(state(&folder), (5, vec![0, 1, 5], marker(1, 3)));
    }

    #[test]
    fn finish_keeping_a_version_above_the_new_one() {
        let (_dir, folder) = folder_with(&[7]);
        swap(&folder, 2).finish_keeping(7).unwrap();
        assert_eq!(state(&folder), (2, vec![2, 7], marker(7, 2)));
    }

    #[test]
    fn finish_keeping_a_missing_version_is_finish() {
        let (_dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish_keeping(9).unwrap();
        assert_eq!(state(&folder), (3, vec![3], None));
    }

    #[test]
    fn finish_never_writes_a_marker() {
        let (_dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish(true).unwrap();
        assert_eq!(state(&folder), (3, vec![3], None));
        assert!(!folder.root().join(REPLACED_PATH).exists());
    }

    #[test]
    fn set_active_version_refuses_the_kept_version_but_reads_still_find_it() {
        let (_dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish_keeping(1).unwrap();
        assert!(matches!(
            folder.root().set_active_version(1),
            Err(GraphFolderError::VersionReplaced(1))
        ));
        folder.root().check_version(1).unwrap();
        folder.root().set_active_version(3).unwrap();
        assert_eq!(state(&folder), (3, vec![0, 1, 3], marker(1, 3)));
    }

    /// Kept 1, overwritten by 3, then staged to 4, inactive.
    fn overwritten_and_staged() -> (TempDir, GraphFolder) {
        let (dir, folder) = folder_with(&[0, 1]);
        swap(&folder, 3).finish_keeping(1).unwrap();
        swap(&folder, 4).finish_inactive().unwrap();
        (dir, folder)
    }

    #[test]
    fn resolve_removes_only_what_it_is_told_and_never_the_active_version() {
        let (_dir, folder) = overwritten_and_staged();
        let resolved = folder.resolve_replaced(1, 3, |listed| {
            assert_eq!(listed, [0, 1, 3, 4]);
            vec![0, 1, 3]
        });
        assert!(resolved.unwrap());
        assert_eq!(state(&folder), (3, vec![3, 4], None));

        // Idempotent: the marker is gone, so nothing is asked or removed.
        let again = folder.resolve_replaced(1, 3, |_| unreachable!());
        assert!(!again.unwrap());
        assert_eq!(state(&folder), (3, vec![3, 4], None));
    }

    #[test]
    fn resolve_back_to_the_kept_version_moves_the_pointer() {
        let (_dir, folder) = overwritten_and_staged();
        assert!(folder.resolve_replaced(1, 1, |_| vec![3, 4]).unwrap());
        assert_eq!(state(&folder), (1, vec![0, 1], None));
    }

    #[test]
    fn resolve_clears_a_write_a_crash_left_between_the_marker_and_the_rename() {
        let (_dir, folder) = folder_with(&[1]);
        let writing = swap(&folder, 3);
        let record = ReplacedRecord {
            kept: 1,
            by: 3,
            whole: vec![1],
        };
        record.write(folder.root()).unwrap();
        drop(writing);

        let resolved = folder.resolve_replaced(1, 1, |listed| {
            assert_eq!(listed, [1]);
            vec![]
        });
        assert!(resolved.unwrap());
        assert_eq!(state(&folder), (1, vec![1], None));
        assert!(!folder.root().join(DIRTY_PATH).exists());
        assert!(!folder.root().join("data3").exists());
    }

    #[test]
    fn resolve_ignores_a_marker_naming_another_version() {
        let (_dir, folder) = overwritten_and_staged();
        assert!(!folder.resolve_replaced(4, 4, |_| unreachable!()).unwrap());
        assert_eq!(state(&folder), (3, vec![0, 1, 3, 4], marker(1, 3)));
    }

    #[test]
    fn resolve_refuses_an_active_version_with_no_folder() {
        let (_dir, folder) = overwritten_and_staged();
        assert!(matches!(
            folder.resolve_replaced(1, 9, |_| unreachable!()),
            Err(GraphFolderError::VersionNotFound(9))
        ));
        assert_eq!(state(&folder), (3, vec![0, 1, 3, 4], marker(1, 3)));
    }

    #[test]
    fn a_copied_data_folder_has_the_same_files_but_for_the_vector_index() {
        let dir = tempfile::tempdir().unwrap();
        let source = DataFolder::new(dir.path().join("source"));
        let nested = source.as_ref().join("graph0").join("nodes");
        fs::create_dir_all(&nested).unwrap();
        fs::create_dir_all(source.as_ref().join("graph0").join("empty")).unwrap();
        fs::create_dir_all(source.vectors_path()).unwrap();
        fs::write(source.graph_meta_path(), b"meta").unwrap();
        fs::write(nested.join("0"), [0u8, 255, 7]).unwrap();
        fs::write(source.vectors_path().join("index"), b"vectors").unwrap();

        let copy = DataFolder::new(dir.path().join("copy"));
        copy.copy_from(&source).unwrap();
        assert_eq!(fs::read(copy.graph_meta_path()).unwrap(), b"meta");
        let copied = copy.as_ref().join("graph0");
        let node_file = fs::read(copied.join("nodes").join("0")).unwrap();
        assert_eq!(node_file, [0, 255, 7]);
        assert!(copied.join("empty").is_dir());
        assert!(!copy.vectors_path().exists());
        assert_eq!(fs::read_dir(&copy).unwrap().count(), 2);
        assert!(copy.copy_from(&source).is_err());
    }

    #[test]
    fn a_directory_that_cannot_be_synced_is_not_an_error() {
        assert!(cannot_sync(&io::Error::from(io::ErrorKind::InvalidInput)));
        assert!(!cannot_sync(&io::Error::from(
            io::ErrorKind::PermissionDenied
        )));
    }

    #[test]
    fn a_removal_cut_short_leaves_no_partial_version() {
        let (_dir, folder) = folder_with(&[0, 1]);
        File::create(folder.root().join("data0").join("file")).unwrap();
        // Stops the removal of data0 once it is renamed, before any of it is removed.
        CUT_REMOVAL_SHORT.set(true);
        assert!(swap(&folder, 2).finish(true).is_err());
        assert_eq!(state(&folder), (2, vec![1, 2], None));
        assert!(matches!(
            folder.root().check_version(0),
            Err(GraphFolderError::VersionNotFound(0))
        ));
        let left = folder.root().join("removing0");
        assert!(left.join("file").exists());

        // The next removal takes what is left.
        swap(&folder, 3).finish(true).unwrap();
        assert_eq!(state(&folder), (3, vec![3], None));
        assert!(!left.exists());
    }
}
