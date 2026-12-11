use crate::{
    db::api::{
        mutation::AdditionOps,
        storage::storage::PersistenceStrategy,
        view::{
            internal::{FilterOps, GraphView},
            StaticGraphViewOps,
        },
    },
    errors::GraphError,
    serialise::{
        metadata::build_graph_metadata,
        parquet::{encode_graph_to_parquet, ParquetDecoder, ParquetEncoder, GRAPH_C_PATH},
    },
};
use raphtory_api::core::storage::graph_folder::{
    get_zip_graph_path, GraphFolder, GraphMetadata, GraphPaths, Metadata, Raph, DEFAULT_DATA_PATH,
    DEFAULT_GRAPH_PATH, GRAPH_META_PATH, ROOT_RAPH_PATH,
};
use std::{
    fs::File,
    io::{Cursor, Read, Seek, Write},
    path::Path,
};
use storage::{Args, Extension};
use zip::{write::SimpleFileOptions, ZipArchive, ZipWriter};

pub trait StableEncode: StaticGraphViewOps + AdditionOps {
    fn encode_to_zip<W: Write + Seek>(&self, writer: ZipWriter<W>) -> Result<(), GraphError>;

    /// Encode the graph into bytes.
    fn encode_to_bytes(&self) -> Result<Vec<u8>, GraphError>;

    /// Encode the graph into the given path.
    fn encode(&self, path: impl Into<GraphFolder>) -> Result<(), GraphError>;
}

impl<T: ParquetEncoder + StaticGraphViewOps + AdditionOps> StableEncode for T {
    fn encode_to_zip<W: Write + Seek>(&self, mut writer: ZipWriter<W>) -> Result<(), GraphError> {
        let graph_meta = build_graph_metadata(self);

        writer.start_file(ROOT_RAPH_PATH, SimpleFileOptions::default())?;
        writer.write_all(&serde_json::to_vec(&Raph::new(DEFAULT_DATA_PATH))?)?;

        writer.start_file(
            [DEFAULT_DATA_PATH, GRAPH_META_PATH].join("/"),
            SimpleFileOptions::default(),
        )?;
        writer.write_all(&serde_json::to_vec(&Metadata {
            path: DEFAULT_GRAPH_PATH.to_string(),
            meta: graph_meta,
            src_version: None,
            src_event_id: None,
        })?)?;

        let graph_prefix = [DEFAULT_DATA_PATH, DEFAULT_GRAPH_PATH].join("/");
        self.encode_parquet_to_zip(&mut writer, graph_prefix)?;
        writer.finish()?;

        Ok(())
    }

    fn encode_to_bytes(&self) -> Result<Vec<u8>, GraphError> {
        let mut bytes = Vec::new();
        let writer = ZipWriter::new(Cursor::new(&mut bytes));
        self.encode_to_zip(writer)?;
        Ok(bytes)
    }

    fn encode(&self, path: impl Into<GraphFolder>) -> Result<(), GraphError> {
        let folder: GraphFolder = path.into();

        if folder.write_as_zip_format {
            let file = File::create_new(folder.root())?;
            self.encode_to_zip(ZipWriter::new(file))?;
        } else {
            let write_folder = folder.init_write()?;
            self.encode_parquet(write_folder.graph_path()?)?;
            let data_folder = write_folder.data_path()?;

            let graph_meta = Metadata {
                path: data_folder.relative_graph_path()?,
                meta: build_graph_metadata(self),
                src_version: None,
                src_event_id: None,
            };

            data_folder.write_graph_meta(graph_meta)?;
            let cleanup_old = true;
            write_folder.finish(cleanup_old)?;
        }

        Ok(())
    }
}

/// How a graph is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaveFormat {
    /// A folder of parquet tables.
    Folder,
    /// The files of [`SaveFormat::Folder`] in a single zip file.
    Zip,
}

impl SaveFormat {
    /// The format of `path` when none is given: a zip if it ends in `.zip`, a folder otherwise.
    pub fn from_path(path: &Path) -> Self {
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"))
        {
            SaveFormat::Zip
        } else {
            SaveFormat::Folder
        }
    }
}

/// Saves `graph`, which can be a filtered view, in a new folder at `path`. An unfiltered graph is
/// saved from its (locked) storage with the internal ids; a filtered view is saved without them.
pub(crate) fn save_to_folder(graph: &impl GraphView, path: &Path) -> Result<(), GraphError> {
    let write_folder = GraphFolder::from(path).init_write()?;
    let meta = if graph.filtered() {
        // a filtered view's ids may have gaps, which a loaded graph can't hold
        let keep_ids = false;
        encode_graph_to_parquet(
            graph,
            write_folder.graph_path()?,
            graph.graph_type(),
            keep_ids,
        )?;
        build_graph_metadata(graph)
    } else {
        // locked, so that writes during the save can't mess with ids
        let storage = graph.core_graph().lock();
        let keep_ids = true;
        encode_graph_to_parquet(
            &storage,
            write_folder.graph_path()?,
            graph.graph_type(),
            keep_ids,
        )?;
        GraphMetadata {
            graph_type: graph.graph_type(), // the storage has no time semantics of its own
            ..build_graph_metadata(&storage)
        }
    };

    let data_folder = write_folder.data_path()?;
    data_folder.write_graph_meta(Metadata {
        path: data_folder.relative_graph_path()?,
        meta: GraphMetadata {
            is_diskgraph: false,
            ..meta
        },
        src_version: None,
        src_event_id: None,
    })?;
    let cleanup_old = false; // the folder was empty
    write_folder.finish(cleanup_old)?;
    Ok(())
}

/// Saves `graph`, which can be a filtered view, in a new zip file at `path`, holding the files
/// [`save_to_folder`] writes. They are written to a temporary folder next to `path` first, so this
/// needs free space for both.
pub(crate) fn save_to_zip(graph: &impl GraphView, path: &Path) -> Result<(), GraphError> {
    // fails before encoding when `path` is taken
    let zip_file = File::create_new(path)?;
    // next to the zip rather than in the system's temporary folder, which may be too small
    let temp_dir = tempfile::tempdir_in(path.parent().unwrap_or(Path::new(".")))?;
    write_zip(graph, zip_file, temp_dir.path())
}

/// Saves `graph`, which can be a filtered view, as the bytes of the zip file [`save_to_zip`]
/// writes. The files are written to the system's temporary folder first.
pub(crate) fn save_to_bytes(graph: &impl GraphView) -> Result<Vec<u8>, GraphError> {
    let mut bytes = Vec::new();
    let temp_dir = tempfile::tempdir()?;
    write_zip(graph, Cursor::new(&mut bytes), temp_dir.path())?;
    Ok(bytes)
}

/// Writes the files [`save_to_folder`] writes to `writer` as a zip, saving them in `temp_dir` first.
fn write_zip<W: Write + Seek>(
    graph: &impl GraphView,
    writer: W,
    temp_dir: &Path,
) -> Result<(), GraphError> {
    let folder = temp_dir.join("graph");
    save_to_folder(graph, &folder)?;
    GraphFolder::from(&folder).zip_from_folder(writer)?;
    Ok(())
}

/// Whether `folder` holds a saved graph, as a zip file or a folder of parquet tables, rather than
/// a disk graph. It looks for the graph metadata table, because the metadata of a graph saved from
/// a disk graph by `save_to_file` wrongly marks it as a disk graph.
pub fn is_saved_graph(folder: &impl GraphPaths) -> bool {
    folder.is_zip()
        || folder
            .graph_path()
            .is_ok_and(|graph_path| graph_path.join(GRAPH_C_PATH).is_dir())
}

pub trait StableDecode: StaticGraphViewOps + AdditionOps {
    // Decode the graph from the given bytes array.
    // `path_for_decoded_graph` gets passed to the newly created graph.
    fn decode_from_bytes_with_config(bytes: &[u8], args: Args) -> Result<Self, GraphError>;

    fn decode_from_bytes(bytes: &[u8]) -> Result<Self, GraphError> {
        Self::decode_from_bytes_with_config(bytes, Args::default())
    }

    fn decode_from_bytes_at(
        bytes: &[u8],
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError>;

    fn decode_from_zip_with_config<R: Read + Seek>(
        reader: ZipArchive<R>,
        args: Args,
    ) -> Result<Self, GraphError>;

    fn decode_from_zip<R: Read + Seek>(reader: ZipArchive<R>) -> Result<Self, GraphError> {
        Self::decode_from_zip_with_config(reader, Args::default())
    }

    fn decode_from_zip_at<R: Read + Seek>(
        reader: ZipArchive<R>,
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError>;

    // Decode the graph from the given path.
    // `path_for_decoded_graph` gets passed to the newly created graph.
    fn decode(path: &(impl GraphPaths + ?Sized)) -> Result<Self, GraphError> {
        Self::decode_with_config(path, Args::default())
    }

    fn decode_with_config(
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError>;

    fn decode_at(
        path: &(impl GraphPaths + ?Sized),
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError>;
}

impl<T: ParquetDecoder + StaticGraphViewOps + AdditionOps> StableDecode for T {
    fn decode_from_bytes_with_config(bytes: &[u8], args: Args) -> Result<Self, GraphError> {
        let cursor = Cursor::new(bytes);
        Self::decode_from_zip_with_config(ZipArchive::new(cursor)?, args)
    }

    fn decode_from_bytes_at(
        bytes: &[u8],
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        let cursor = Cursor::new(bytes);
        Self::decode_from_zip_at(ZipArchive::new(cursor)?, target, args)
    }

    fn decode_from_zip_with_config<R: Read + Seek>(
        mut reader: ZipArchive<R>,
        args: Args,
    ) -> Result<Self, GraphError> {
        let graph_prefix = get_zip_graph_path(&mut reader)?;
        let graph = Self::decode_parquet_from_zip(&mut reader, None, graph_prefix, args)?;

        Ok(graph)
    }

    fn decode_from_zip_at<R: Read + Seek>(
        mut reader: ZipArchive<R>,
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        if !Extension::disk_storage_enabled() {
            return Err(GraphError::DiskGraphNotEnabled);
        }

        target.init()?;

        let graph_prefix = get_zip_graph_path(&mut reader)?;
        let graph = Self::decode_parquet_from_zip(
            &mut reader,
            Some(target.graph_path()?.as_path()),
            graph_prefix,
            args,
        )?;
        let graph_meta = Metadata {
            path: target.relative_graph_path()?,
            meta: build_graph_metadata(&graph),
            src_version: None,
            src_event_id: None,
        };

        target.write_graph_meta(graph_meta)?;

        Ok(graph)
    }

    fn decode_with_config(
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        if path.is_zip() {
            let reader = path.read_zip()?;
            Self::decode_from_zip_with_config(reader, args)
        } else {
            Self::decode_parquet(&path.graph_path()?, None, args)
        }
    }

    fn decode_at(
        path: &(impl GraphPaths + ?Sized),
        target: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<Self, GraphError> {
        if path.is_zip() {
            // also checks for disk storage, sets up `target` and writes its metadata
            return Self::decode_from_zip_at(path.read_zip()?, target, args);
        }
        if !Extension::disk_storage_enabled() {
            return Err(GraphError::DiskGraphNotEnabled);
        }

        target.init()?;
        let graph = Self::decode_parquet(
            path.graph_path()?,
            Some(target.graph_path()?.as_path()),
            args,
        )?;

        let graph_meta = Metadata {
            path: target.relative_graph_path()?,
            meta: build_graph_metadata(&graph),
            src_version: None,
            src_event_id: None,
        };

        target.write_graph_meta(graph_meta)?;

        Ok(graph)
    }
}
