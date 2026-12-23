//! Raphtory container format for managing graph data.
//!
//! Folder structure:
//!
//! GraphFolder
//! ├── raph.json    # Metadata file (json: {path: "data{id}"}) pointing at the active data folder
//! ├── (dirty.json) # Optional, has same format as raph.json; present only during atomic swap of data folders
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
/// Optional archive entry mapping repeated file names to their original file.
pub const UPLOAD_LINKS: &str = ".raphtory-hardlinks.json";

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

        Ok(())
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
            let mut zip = self.read_zip()?;
            let data_path = get_zip_data_path(&mut zip)?;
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
            return read_zip_graph_meta(&mut self.read_zip()?);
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

                if data_dir.starts_with(DATA_PATH) {
                    versions.insert(parse_path_pointer(data_dir, DATA_PATH)?);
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

                if let Some(name) = entry.file_name().to_str() {
                    if name.starts_with(DATA_PATH) {
                        versions.insert(parse_path_pointer(name, DATA_PATH)?);
                    }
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

        if let Some(dirty_path) = read_path_pointer(self.root(), DIRTY_PATH, DATA_PATH)? {
            let dirty_version = parse_path_pointer(&dirty_path, DATA_PATH)?;
            if version == dirty_version {
                return Err(GraphFolderError::VersionInProgress(version));
            }
        }

        if !self.all_versions()?.contains(&version) {
            return Err(GraphFolderError::VersionNotFound(version));
        }

        Raph::from_version(version).write(&self.root().join(ROOT_RAPH_PATH))?;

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
}

impl GraphPaths for GraphFolder {
    fn root(&self) -> &Path {
        &self.root
    }
}

impl GraphFolder {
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

    /// Open a fresh stage at a number already reserved by a workspace owner.
    /// Never recycle an interrupted swap or remove a completed version.
    pub fn init_reserved_swap(
        self,
        version: u32,
    ) -> Result<WriteableGraphFolder, GraphFolderError> {
        if self.is_zip() {
            return Err(GraphFolderError::ZippedGraphCannotBeSwapped);
        }
        let pointer = Raph::from_version(version);
        fs::create_dir(self.root.join(&pointer.path))?;
        pointer.write(&self.root.join(DIRTY_PATH))?;
        Ok(WriteableGraphFolder { path: self.root })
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
            self.write_zip(ZipWriter::new(writer), false, None)?;
        }
        Ok(())
    }

    /// Keep full file payloads for standalone receivers. Batch receivers can
    /// additionally reconstruct links across versions from the optional index.
    pub fn zip_for_upload<W: Write + Seek>(
        &self,
        zip: ZipWriter<W>,
        active_meta: Option<Metadata>,
    ) -> Result<(), GraphFolderError> {
        self.write_zip(zip, true, active_meta)
    }

    fn write_zip<W: Write + Seek>(
        &self,
        mut zip: ZipWriter<W>,
        upload: bool,
        active_meta: Option<Metadata>,
    ) -> Result<(), GraphFolderError> {
        #[cfg(unix)]
        let mut seen = std::collections::HashMap::new();
        let mut links = std::collections::BTreeMap::<String, String>::new();
        let meta_path = active_meta
            .as_ref()
            .map(|_| self.graph_meta_path())
            .transpose()?;
        for entry in WalkDir::new(&self.root) {
            let entry = entry.map_err(io::Error::from)?;
            let path = entry.path();
            let relative = path
                .strip_prefix(&self.root)
                .map_err(|e| GraphFolderError::IOErrorMsg(e.to_string()))?;
            let name = relative
                .components()
                .map(|part| part.as_os_str().to_string_lossy())
                .join("/");
            if entry.file_type().is_symlink() && upload {
                return Err(GraphFolderError::InvalidGraphPath(path.into()));
            }
            if path.is_file() {
                zip.start_file::<_, ()>(name.clone(), FileOptions::default().large_file(upload))?;
                if let Some(meta) = active_meta
                    .as_ref()
                    .filter(|_| meta_path.as_deref() == Some(path))
                {
                    serde_json::to_writer(&mut zip, meta)?;
                    continue;
                }
                let mut file = File::open(path)?;
                #[cfg(unix)]
                if upload {
                    use std::os::unix::fs::MetadataExt;
                    let stat = file.metadata()?;
                    if stat.nlink() > 1 {
                        let original = seen
                            .entry((stat.dev(), stat.ino()))
                            .or_insert_with(|| name.clone());
                        if *original != name {
                            links.insert(name, original.clone());
                        }
                    }
                }
                io::copy(&mut file, &mut zip)?;
            } else if path.is_dir() && !name.is_empty() {
                zip.add_directory::<_, ()>(name, FileOptions::default())?;
            }
        }
        if !links.is_empty() {
            zip.start_file::<_, ()>(UPLOAD_LINKS, FileOptions::default())?;
            serde_json::to_writer(&mut zip, &links)?;
        }
        zip.finish()?;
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
    /// Removes the previous `data{id}` folder if `cleanup_old` is true.
    ///
    /// Returns an error if there is no write in progress.
    pub fn finish(self, cleanup_old: bool) -> Result<GraphFolder, GraphFolderError> {
        let old_data_folder = read_path_pointer(self.root(), ROOT_RAPH_PATH, DATA_PATH)?;

        fs::rename(
            self.root().join(DIRTY_PATH),
            self.root().join(ROOT_RAPH_PATH),
        )?;

        if cleanup_old {
            if let Some(old_data_folder) = old_data_folder {
                let old_data_path = self.root().join(old_data_folder);

                if old_data_path.is_dir() {
                    fs::remove_dir_all(old_data_path)?;
                }
            }
        }

        Ok(GraphFolder {
            root: self.path,
            write_as_zip_format: false,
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

        Ok(GraphFolder {
            root: self.path,
            write_as_zip_format: false,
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

impl<P: AsRef<Path>> From<P> for GraphFolder {
    fn from(value: P) -> Self {
        let path: &Path = value.as_ref();
        Self {
            root: path.to_path_buf(),
            write_as_zip_format: false,
        }
    }
}

impl From<&GraphFolder> for GraphFolder {
    fn from(value: &GraphFolder) -> Self {
        value.clone()
    }
}
