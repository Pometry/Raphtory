use crate::{
    arrow_loader::df_loaders::edges::ColumnNames,
    db::{
        api::{state::ops::GraphView, storage::storage::Storage, view::MaterializedGraph},
        graph::views::deletion_graph::PersistentGraph,
    },
    errors::GraphError,
    io::parquet_loaders::{
        get_parquet_file_paths, load_edge_deletions_from_parquet, load_edge_metadata_from_parquet,
        load_edges_from_parquet, load_graph_props_from_parquet, load_node_metadata_from_parquet,
        load_nodes_from_parquet, process_parquet_file_to_df,
    },
    parquet_encoder::{
        encode_edge_cprop, encode_edge_deletions, encode_edge_tprop, encode_graph_cprop,
        encode_graph_tprop, encode_nodes_cprop, encode_nodes_tprop, RecordBatchSink, DST_GID_COL,
        DST_VID_COL, EDGE_COL_ID, EDGE_INTERNAL_COLS, LAYER_COL, LAYER_ID_COL, NODE_GID_COL,
        NODE_INTERNAL_COLS, NODE_VID_COL, SECONDARY_INDEX_COL, SRC_GID_COL, SRC_VID_COL, TIME_COL,
        TYPE_COL, TYPE_ID_COL,
    },
    prelude::*,
};
use arrow::{array::RecordBatch, datatypes::SchemaRef};
use itertools::Itertools;
use parquet::{
    arrow::{arrow_reader::ArrowReaderMetadata, ArrowWriter},
    basic::Compression,
    file::{metadata::KeyValue, properties::WriterProperties},
};
use raphtory_api::{
    core::{
        entities::properties::prop::prop_col::lift_property_col, storage::graph_folder::GraphPaths,
    },
    GraphType,
};
use raphtory_storage::{core_ops::CoreGraphOps, graph::graph::GraphStorage};
use std::{
    fs::File,
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use storage::Args;
use tracing::error;
use walkdir::WalkDir;
use zip::{write::FileOptions, ZipArchive, ZipWriter};

pub trait ParquetEncoder {
    /// Encode the graph as parquet data to the zip writer
    /// (note the writer is still open for appending more data after calling this function)
    ///
    /// The graph data will be written at `prefix` inside the zip.
    fn encode_parquet_to_zip<W: Write + Seek, P: AsRef<Path>>(
        &self,
        mut zip_writer: &mut ZipWriter<W>,
        prefix: P,
    ) -> Result<(), GraphError> {
        let prefix = prefix.as_ref();
        // Encode to a tmp dir using parquet, then zip it to the writer
        let temp_dir = tempfile::tempdir()?;
        self.encode_parquet(&temp_dir)?;

        // Walk through the directory and add files and directories to the zip.
        // Files and directories are stored in the archive under `prefix`.
        for entry in WalkDir::new(temp_dir.path())
            .into_iter()
            .filter_map(Result::ok)
        {
            let path = entry.path();

            let relative_path = path.strip_prefix(temp_dir.path()).map_err(|e| {
                GraphError::IOErrorMsg(format!("Failed to strip prefix from path: {}", e))
            })?;

            // Attach `prefix` to the relative path so the entry is stored under it.
            let zip_entry_name = prefix.join(relative_path).to_string_lossy().into_owned();

            if path.is_file() {
                zip_writer.start_file::<_, ()>(zip_entry_name, FileOptions::<()>::default())?;
                let mut file = File::open(path)?;
                std::io::copy(&mut file, &mut zip_writer)?;
            } else if path.is_dir() {
                // Add empty directories to the zip
                zip_writer.add_directory::<_, ()>(zip_entry_name, FileOptions::<()>::default())?;
            }
        }

        Ok(())
    }

    fn encode_parquet(&self, path: impl AsRef<Path>) -> Result<(), GraphError>;
}

pub trait ParquetDecoder: Sized {
    fn decode_parquet_from_bytes<P: AsRef<Path>>(
        bytes: &[u8],
        path_for_decoded_graph: Option<&Path>,
        prefix: P,
        args: Args,
    ) -> Result<Self, GraphError> {
        // Read directly from an in-memory cursor
        let mut reader = ZipArchive::new(std::io::Cursor::new(bytes))?;
        Self::decode_parquet_from_zip(&mut reader, path_for_decoded_graph, prefix, args)
    }

    fn decode_parquet_from_zip<R: Read + Seek, P: AsRef<Path>>(
        zip: &mut ZipArchive<R>,
        path_for_decoded_graph: Option<&Path>,
        prefix: P,
        args: Args,
    ) -> Result<Self, GraphError> {
        let prefix = prefix.as_ref();
        // Unzip to a temp dir and decode parquet from there
        let temp_dir = tempfile::tempdir()?;

        for i in 0..zip.len() {
            let mut file = zip.by_index(i)?;
            let zip_entry_name = match file.enclosed_name() {
                Some(name) => name,
                None => continue,
            };

            if let Ok(relative_path) = zip_entry_name.strip_prefix(prefix) {
                let out_path = temp_dir.path().join(relative_path);
                if file.is_dir() {
                    std::fs::create_dir_all(&out_path)?;
                } else {
                    // Create any parent directories
                    if let Some(parent) = out_path.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    let mut out_file = File::create(&out_path)?;
                    std::io::copy(&mut file, &mut out_file)?;
                }
            }
        }
        Self::decode_parquet(temp_dir.path(), path_for_decoded_graph, args)
    }

    fn decode_parquet(
        path: impl AsRef<Path>,
        path_for_decoded_graph: Option<&Path>,
        args: Args,
    ) -> Result<Self, GraphError>;
}

impl ParquetEncoder for Graph {
    fn encode_parquet(&self, path: impl AsRef<Path>) -> Result<(), GraphError> {
        let gs = self.core_graph().lock();
        let keep_ids = true;
        // unfiltered, so the locked storage can stand in for `self`, and reading through it is faster
        encode_graph_to_parquet(&gs, &gs, path, GraphType::EventGraph, keep_ids)
    }
}

impl ParquetEncoder for PersistentGraph {
    fn encode_parquet(&self, path: impl AsRef<Path>) -> Result<(), GraphError> {
        let gs = self.core_graph().lock();
        let keep_ids = true;
        // unfiltered, so the locked storage can stand in for `self`, and reading through it is faster
        encode_graph_to_parquet(&gs, &gs, path, GraphType::PersistentGraph, keep_ids)
    }
}

impl ParquetEncoder for MaterializedGraph {
    fn encode_parquet(&self, path: impl AsRef<Path>) -> Result<(), GraphError> {
        match self {
            MaterializedGraph::EventGraph(graph) => graph.encode_parquet(path),
            MaterializedGraph::PersistentGraph(persistent_graph) => {
                persistent_graph.encode_parquet(path)
            }
        }
    }
}

impl ParquetDecoder for Graph {
    fn decode_parquet(
        path: impl AsRef<Path>,
        path_for_decoded_graph: Option<&Path>,
        args: Args,
    ) -> Result<Self, GraphError> {
        let batch_size = None;
        let storage = decode_graph_storage(&path, batch_size, path_for_decoded_graph, args)?;
        Ok(Graph::from(storage))
    }
}

impl ParquetDecoder for PersistentGraph {
    fn decode_parquet(
        path: impl AsRef<Path>,
        path_for_decoded_graph: Option<&Path>,
        args: Args,
    ) -> Result<Self, GraphError> {
        let batch_size = None;
        let storage = decode_graph_storage(&path, batch_size, path_for_decoded_graph, args)?;
        Ok(PersistentGraph(storage))
    }
}

impl ParquetDecoder for MaterializedGraph {
    fn decode_parquet(
        path: impl AsRef<Path>,
        path_for_decoded_graph: Option<&Path>,
        args: Args,
    ) -> Result<Self, GraphError> {
        let batch_size = None;
        let graph_type = decode_graph_type(&path)?;
        let storage = decode_graph_storage(&path, batch_size, path_for_decoded_graph, args)?;

        match graph_type {
            GraphType::EventGraph => Ok(MaterializedGraph::EventGraph(Graph::from(storage))),
            GraphType::PersistentGraph => {
                Ok(MaterializedGraph::PersistentGraph(PersistentGraph(storage)))
            }
        }
    }
}

pub const EDGES_T_PATH: &str = "edges_t";
pub const EDGES_D_PATH: &str = "edges_d"; // deletions
pub const EDGES_C_PATH: &str = "edges_c";
pub const NODES_T_PATH: &str = "nodes_t";
pub const NODES_C_PATH: &str = "nodes_c";
pub const GRAPH_T_PATH: &str = "graph_t";
pub const GRAPH_C_PATH: &str = "graph_c";
const GRAPH_TYPE: &str = "graph_type";
const EVENT_GRAPH_TYPE: &str = "rap_event_graph";
const PERSISTENT_GRAPH_TYPE: &str = "rap_persistent_graph";

impl<W> RecordBatchSink for ArrowWriter<W>
where
    W: Write + Seek + Send,
{
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), GraphError> {
        ArrowWriter::write(self, &batch)?;
        ArrowWriter::flush(self)?;
        Ok(())
    }

    fn finish(self) -> Result<(), GraphError> {
        self.close()?;
        Ok(())
    }
}

/// Writes batches to a parquet file, keeping only some of their columns.
struct ParquetFileSink {
    writer: ArrowWriter<File>,
    /// The columns of each batch to write.
    columns: Vec<usize>,
}

impl RecordBatchSink for ParquetFileSink {
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), GraphError> {
        RecordBatchSink::send_batch(&mut self.writer, batch.project(&self.columns)?)
    }

    fn finish(self) -> Result<(), GraphError> {
        RecordBatchSink::finish(self.writer)
    }
}

/// A sink that writes batches of `schema` to file number `file_id` in `root_dir`, without the
/// fixed columns named in `dropped_cols`.
fn create_arrow_writer_sink(
    root_dir: &Path,
    schema: SchemaRef,
    file_id: usize,
    filename_num_digits: usize,
    key_value_metadata: Option<Vec<KeyValue>>,
    dropped_cols: &[&str],
) -> Result<ParquetFileSink, GraphError> {
    std::fs::create_dir_all(root_dir)?;

    // the fixed columns come first, so `index_of` finds them before any property of the same name
    let dropped: Vec<usize> = dropped_cols
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();
    let columns: Vec<usize> = (0..schema.fields().len())
        .filter(|i| !dropped.contains(i))
        .collect();

    let writer_properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_key_value_metadata(key_value_metadata)
        .build();

    let filename = format!("{file_id:0filename_num_digits$}.parquet");
    let node_file = File::create(root_dir.join(filename))?;
    let writer = ArrowWriter::try_new(
        node_file,
        Arc::new(schema.project(&columns)?),
        Some(writer_properties),
    )?;
    Ok(ParquetFileSink { writer, columns })
}

/// Writes the tables of `g` into `path`, one folder per table. `graph_locked` is the caller's lock of
/// `g`'s storage, held for the whole encoding so that every table sees the same state. Without
/// `keep_ids`, the node and edge tables leave out the internal ids, since they may have gaps when `g`
/// is a filtered view.
pub(crate) fn encode_graph_to_parquet<G: GraphView>(
    g: &G,
    graph_locked: &GraphStorage,
    path: impl AsRef<Path>,
    graph_type: GraphType,
    keep_ids: bool,
) -> Result<(), GraphError> {
    let base_dir = path.as_ref();
    let edge_t_file_id = AtomicUsize::new(0);
    let edge_c_file_id = AtomicUsize::new(0);
    let edge_d_file_id = AtomicUsize::new(0);
    let (excluded_node_cols, excluded_edge_cols): (&[&str], &[&str]) = if keep_ids {
        (&[], &[])
    } else {
        (&NODE_INTERNAL_COLS, &EDGE_INTERNAL_COLS)
    };

    encode_edge_tprop(g, graph_locked, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_T_PATH),
            schema.clone(),
            edge_t_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
            excluded_edge_cols,
        )
    })?;
    encode_edge_cprop(g, graph_locked, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_C_PATH),
            schema.clone(),
            edge_c_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
            excluded_edge_cols,
        )
    })?;
    encode_edge_deletions(g, graph_locked, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_D_PATH),
            schema.clone(),
            edge_d_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
            excluded_edge_cols,
        )
    })?;
    encode_nodes_tprop(g, graph_locked, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(NODES_T_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
            excluded_node_cols,
        )
    })?;
    encode_nodes_cprop(g, graph_locked, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(NODES_C_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
            excluded_node_cols,
        )
    })?;
    encode_graph_tprop(g, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(GRAPH_T_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
            &[],
        )
    })?;
    encode_graph_cprop(g, |schema, chunk, num_digits| {
        let graph_type_str = match graph_type {
            GraphType::EventGraph => EVENT_GRAPH_TYPE,
            GraphType::PersistentGraph => PERSISTENT_GRAPH_TYPE,
        };
        let key_value_metadata = vec![KeyValue::new(
            GRAPH_TYPE.to_string(),
            Some(graph_type_str.to_string()),
        )];

        create_arrow_writer_sink(
            &base_dir.join(GRAPH_C_PATH),
            schema.clone(),
            chunk,
            num_digits,
            Some(key_value_metadata),
            &[],
        )
    })?;
    Ok(())
}

fn decode_graph_storage(
    path: impl AsRef<Path>,
    batch_size: Option<usize>,
    path_for_decoded_graph: Option<&Path>,
    args: Args,
) -> Result<Arc<Storage>, GraphError> {
    let graph = if let Some(storage_path) = path_for_decoded_graph {
        Arc::new(Storage::new_at_path_with_config(storage_path, args)?)
    } else {
        Arc::new(Storage::new_with_config(args)?)
    };

    let c_graph_path = path.as_ref().join(GRAPH_C_PATH);

    {
        let exclude = vec![TIME_COL];
        let (c_props, _) = collect_prop_columns(&c_graph_path, &exclude)?;
        let c_props = c_props.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        load_graph_props_from_parquet(
            &graph,
            &c_graph_path,
            TIME_COL,
            None,
            &[],
            &c_props,
            batch_size,
            None,
        )?;
    }

    let t_graph_path = path.as_ref().join(GRAPH_T_PATH);

    if std::fs::exists(&t_graph_path)? {
        let exclude = vec![TIME_COL, SECONDARY_INDEX_COL];
        let (t_props, _) = collect_prop_columns(&t_graph_path, &exclude)?;
        let t_props = t_props.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        load_graph_props_from_parquet(
            &graph,
            &t_graph_path,
            TIME_COL,
            Some(SECONDARY_INDEX_COL),
            &t_props,
            &[],
            batch_size,
            None,
        )?;
    }

    // filtered views saved by `save` have no internal ids, so their nodes and edges are found by
    // name. Only the node table is checked: the edge and layer ids are assumed to be there exactly
    // when the node ids are, since nothing writes one without the other (currently).
    let resolve_nodes = !has_internal_ids(path.as_ref())?;
    let (node_col, src_col, dst_col) = if resolve_nodes {
        (NODE_GID_COL, SRC_GID_COL, DST_GID_COL)
    } else {
        (NODE_VID_COL, SRC_VID_COL, DST_VID_COL)
    };
    let mut edge_columns = ColumnNames::new(
        TIME_COL,
        Some(SECONDARY_INDEX_COL),
        src_col,
        dst_col,
        Some(LAYER_COL),
    );
    if !resolve_nodes {
        edge_columns = edge_columns
            .with_layer_id_col(LAYER_ID_COL)
            .with_edge_id_col(EDGE_COL_ID);
    }

    let c_node_path = path.as_ref().join(NODES_C_PATH);

    if std::fs::exists(&c_node_path)? {
        let exclude = vec![NODE_GID_COL, NODE_VID_COL, TYPE_COL, TYPE_ID_COL];
        let (c_prop_columns, _) = collect_prop_columns(&c_node_path, &exclude)?;
        let c_prop_columns = c_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        // node metadata first, as it creates the nodes: at their saved ids, or by name with `create_missing_nodes`
        let create_missing_nodes = true;
        load_node_metadata_from_parquet(
            &graph,
            &c_node_path,
            NODE_GID_COL,
            None,
            Some(TYPE_COL),
            (!resolve_nodes).then_some(NODE_VID_COL),
            (!resolve_nodes).then_some(TYPE_ID_COL),
            &c_prop_columns,
            None,
            None,
            None,
            batch_size,
            None,
            create_missing_nodes,
        )?;
    }

    let t_node_path = path.as_ref().join(NODES_T_PATH);

    if std::fs::exists(&t_node_path)? {
        let exclude = vec![
            NODE_GID_COL,
            NODE_VID_COL,
            TYPE_COL,
            TIME_COL,
            SECONDARY_INDEX_COL,
            LAYER_COL,
            LAYER_ID_COL,
        ];
        let (t_prop_columns, _) = collect_prop_columns(&t_node_path, &exclude)?;
        let t_prop_columns = t_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        // by name, a node's rows need its type
        load_nodes_from_parquet(
            &graph,
            &t_node_path,
            TIME_COL,
            Some(SECONDARY_INDEX_COL),
            node_col,
            None,
            resolve_nodes.then_some(TYPE_COL),
            &t_prop_columns,
            &[],
            None,
            None,
            Some(LAYER_COL),
            (!resolve_nodes).then_some(LAYER_ID_COL),
            batch_size,
            resolve_nodes,
            None,
        )?;
    }

    let t_edge_path = path.as_ref().join(EDGES_T_PATH);

    if std::fs::exists(&t_edge_path)? {
        let exclude = vec![
            TIME_COL,
            SECONDARY_INDEX_COL,
            SRC_VID_COL,
            SRC_GID_COL,
            DST_VID_COL,
            DST_GID_COL,
            LAYER_COL,
            LAYER_ID_COL,
            EDGE_COL_ID,
        ];
        let (t_prop_columns, _) = collect_prop_columns(&t_edge_path, &exclude)?;
        let t_prop_columns = t_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_edges_from_parquet(
            &graph,
            &t_edge_path,
            edge_columns,
            resolve_nodes,
            &t_prop_columns,
            &[],
            None,
            None,
            batch_size,
            None,
        )?;
    }

    // before the edge metadata, which can't create the edges that only have deletions
    let d_edge_path = path.as_ref().join(EDGES_D_PATH);

    if std::fs::exists(&d_edge_path)? {
        load_edge_deletions_from_parquet(
            graph.core_graph(),
            &d_edge_path,
            edge_columns,
            None,
            resolve_nodes,
            batch_size,
            None,
        )?;
    }

    let c_edge_path = path.as_ref().join(EDGES_C_PATH);

    if std::fs::exists(&c_edge_path)? {
        let exclude = vec![
            SRC_VID_COL,
            SRC_GID_COL,
            DST_VID_COL,
            DST_GID_COL,
            LAYER_COL,
            EDGE_COL_ID,
        ];
        let (c_prop_columns, _) = collect_prop_columns(&c_edge_path, &exclude)?;
        let metadata = c_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_edge_metadata_from_parquet(
            &graph,
            &c_edge_path,
            src_col,
            dst_col,
            &metadata,
            None,
            None,
            Some(LAYER_COL),
            batch_size,
            None,
            resolve_nodes,
        )?;
    }

    Ok(graph)
}

/// Whether the node and edge tables in `path` hold the internal ids, which `save` leaves out for
/// filtered views.
fn has_internal_ids(path: &Path) -> Result<bool, GraphError> {
    let c_node_path = path.join(NODES_C_PATH);
    if !std::fs::exists(&c_node_path)? {
        return Ok(false); // a graph without nodes has no node or edge tables
    }
    let (columns, _) = collect_prop_columns(&c_node_path, &[])?;
    Ok(columns.iter().any(|col| col == NODE_VID_COL))
}

pub fn decode_graph_metadata(
    path: &impl GraphPaths,
) -> Result<Vec<(String, Option<Prop>)>, GraphError> {
    let c_graph_path = path.graph_path()?.join(GRAPH_C_PATH);
    let exclude = vec![TIME_COL];
    let (c_props, _) = collect_prop_columns(&c_graph_path, &exclude)?;
    let c_props = c_props.iter().map(|s| s.as_str()).collect::<Vec<_>>();
    let mut result: Vec<(String, Option<Prop>)> =
        c_props.iter().map(|s| (s.to_string(), None)).collect();

    for path in get_parquet_file_paths(&c_graph_path)? {
        let df_view = process_parquet_file_to_df(path.as_path(), Some(&c_props), None, None)?;
        for chunk in df_view.chunks {
            let chunk = chunk?;
            for (col, res) in chunk.chunk.into_iter().zip(&mut result) {
                if let Some(value) = lift_property_col(&col).get(0) {
                    res.1 = Some(value);
                }
            }
        }
    }
    Ok(result)
}

fn decode_graph_type(path: impl AsRef<Path>) -> Result<GraphType, GraphError> {
    let c_graph_path = path.as_ref().join(GRAPH_C_PATH);

    // Assume event graph as default
    if !std::fs::exists(&c_graph_path)? {
        return Ok(GraphType::EventGraph);
    }

    let exclude = vec![TIME_COL];
    let (_, g_type) = collect_prop_columns(&c_graph_path, &exclude)?;

    g_type.ok_or_else(|| GraphError::LoadFailure("Graph type not found".to_string()))
}

fn collect_prop_columns(
    path: &Path,
    exclude: &[&str],
) -> Result<(Vec<String>, Option<GraphType>), GraphError> {
    let prop_columns_fn =
        |path: &Path, exclude: &[&str]| -> Result<(Vec<String>, Option<GraphType>), GraphError> {
            let reader = ArrowReaderMetadata::load(&File::open(path)?, Default::default())?;
            let cols = reader
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().to_string())
                .filter(|f_name| !exclude.iter().any(|ex| ex == f_name))
                .collect_vec();
            let graph_type = reader
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .and_then(|meta| {
                    meta.iter()
                        .find(|kv| kv.key == GRAPH_TYPE)
                        .and_then(|kv| kv.value.as_ref())
                        .and_then(|v| match v.as_ref() {
                            EVENT_GRAPH_TYPE => Some(GraphType::EventGraph),
                            PERSISTENT_GRAPH_TYPE => Some(GraphType::PersistentGraph),
                            _ => None,
                        })
                });
            Ok((cols, graph_type))
        };

    let mut prop_columns = vec![];
    let mut g_type: Option<GraphType> = None;

    // Collect columns from just the first file
    if let Some(path) = ls_parquet_files(path)?.next() {
        let (columns, tpe) = prop_columns_fn(&path, exclude)?;

        if g_type.is_none() {
            g_type = tpe;
        }

        prop_columns.extend_from_slice(&columns);
    }

    Ok((prop_columns, g_type))
}

fn ls_parquet_files(dir: &Path) -> Result<impl Iterator<Item = PathBuf>, GraphError> {
    Ok(std::fs::read_dir(dir)
        .inspect_err(|err| {
            error!("Error reading directory {}: {}", dir.display(), err);
        })? // print out the path if it's missing
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "parquet")))
}
