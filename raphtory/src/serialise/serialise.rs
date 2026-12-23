use crate::{
    db::api::{
        mutation::AdditionOps, storage::storage::PersistenceStrategy, view::StaticGraphViewOps,
    },
    errors::GraphError,
    serialise::{
        metadata::{build_export_metadata, build_graph_metadata},
        parquet::{ParquetDecoder, ParquetEncoder},
    },
};
use raphtory_api::core::storage::graph_folder::{
    get_zip_graph_path, GraphFolder, GraphPaths, Metadata, Raph, DEFAULT_DATA_PATH,
    DEFAULT_GRAPH_PATH, GRAPH_META_PATH, ROOT_RAPH_PATH,
};
use raphtory_storage::mutation::addition_ops::InternalAdditionOps;
use std::{
    fs::File,
    io::{Cursor, Read, Seek, Write},
};
use storage::{Args, Extension};
use walkdir::WalkDir;
use zip::{write::SimpleFileOptions, ZipArchive, ZipWriter};

pub trait StableEncode: StaticGraphViewOps + AdditionOps {
    fn encode_to_zip<W: Write + Seek>(&self, writer: ZipWriter<W>) -> Result<(), GraphError>;

    /// Archive a disk graph's own storage files.
    fn encode_diskgraph_to_zip<W: Write + Seek>(
        &self,
        writer: ZipWriter<W>,
    ) -> Result<(), GraphError>;

    /// Encode the graph into bytes.
    fn encode_to_bytes(&self) -> Result<Vec<u8>, GraphError>;

    /// Encode the graph into the given path.
    fn encode(&self, path: impl Into<GraphFolder>) -> Result<(), GraphError>;
}

impl<T: ParquetEncoder + StaticGraphViewOps + AdditionOps> StableEncode for T {
    fn encode_to_zip<W: Write + Seek>(&self, mut writer: ZipWriter<W>) -> Result<(), GraphError> {
        let is_diskgraph = false;
        let graph_prefix = start_graph_zip(&mut writer, self, is_diskgraph)?;
        self.encode_parquet_to_zip(&mut writer, graph_prefix)?;
        writer.finish()?;

        Ok(())
    }

    fn encode_diskgraph_to_zip<W: Write + Seek>(
        &self,
        mut writer: ZipWriter<W>,
    ) -> Result<(), GraphError> {
        let graph_path = self.disk_storage_path().ok_or(GraphError::NotADiskGraph)?;

        // Flush dirty writes to disk so they are included in the zip.
        let mut write_locked_graph = self.core_graph().write_lock()?;
        write_locked_graph.flush()?;

        // Consume the write_locked_graph so the graph can be read, but hold onto
        // the bulk_load_guard to prevent incoming writes.
        let _bulk_load_guard = write_locked_graph.into_bulk_load_guard();

        // A server graph is a versioned folder. The current handle's counts
        // may have changed since the last metadata refresh.
        if let Ok(folder) = GraphFolder::from_graph_path(graph_path) {
            if folder.graph_path()? == graph_path {
                let mut meta = folder.read_graph_meta()?;
                meta.meta = build_graph_metadata(self);
                folder.zip_for_upload(writer, Some(meta))?;
                return Ok(());
            }
        }

        let is_diskgraph = true;
        let graph_prefix = start_graph_zip(&mut writer, self, is_diskgraph)?;
        let options = SimpleFileOptions::default().large_file(true);

        for entry in WalkDir::new(graph_path) {
            let entry = entry.map_err(std::io::Error::from)?;
            if entry.file_type().is_file() {
                let relative = entry
                    .path()
                    .strip_prefix(graph_path)
                    .map_err(|e| GraphError::IOErrorMsg(e.to_string()))?;
                let name = relative
                    .components()
                    .map(|part| part.as_os_str().to_string_lossy())
                    .fold(graph_prefix.clone(), |name, part| name + "/" + &part);
                writer.start_file(name, options)?;
                std::io::copy(&mut File::open(entry.path())?, &mut writer)?;
            }
        }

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
                meta: build_export_metadata(self),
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

/// Write the folder pointer and graph meta; returns the prefix the graph's files go under.
fn start_graph_zip<W: Write + Seek>(
    writer: &mut ZipWriter<W>,
    graph: &(impl StaticGraphViewOps + AdditionOps),
    is_diskgraph: bool,
) -> Result<String, GraphError> {
    writer.start_file(ROOT_RAPH_PATH, SimpleFileOptions::default())?;
    writer.write_all(&serde_json::to_vec(&Raph::new(DEFAULT_DATA_PATH))?)?;

    writer.start_file(
        [DEFAULT_DATA_PATH, GRAPH_META_PATH].join("/"),
        SimpleFileOptions::default(),
    )?;

    writer.write_all(&serde_json::to_vec(&Metadata {
        path: DEFAULT_GRAPH_PATH.to_string(),
        meta: if is_diskgraph {
            build_graph_metadata(graph)
        } else {
            build_export_metadata(graph)
        },
        src_version: None,
        src_event_id: None,
    })?)?;

    Ok([DEFAULT_DATA_PATH, DEFAULT_GRAPH_PATH].join("/"))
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
        target.init()?;

        let graph = if path.is_zip() {
            let reader = path.read_zip()?;
            Self::decode_from_zip_at(reader, target, args)?
        } else {
            Self::decode_parquet(
                path.graph_path()?,
                Some(target.graph_path()?.as_path()),
                args,
            )?
        };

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
