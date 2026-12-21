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
        DST_VID_COL, EDGE_COL_ID, EVENT_ID_COL, LAYER_COL, LAYER_ID_COL, NODE_GID_COL,
        NODE_VID_COL, SRC_GID_COL, SRC_VID_COL, TIME_COL, TYPE_COL, TYPE_ID_COL,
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
use raphtory_storage::core_ops::CoreGraphOps;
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
        encode_graph_storage_to_parquet(&gs, path, GraphType::EventGraph)
    }
}

impl ParquetEncoder for PersistentGraph {
    fn encode_parquet(&self, path: impl AsRef<Path>) -> Result<(), GraphError> {
        let gs = self.core_graph().lock();
        encode_graph_storage_to_parquet(&gs, path, GraphType::PersistentGraph)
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

/// Names of the fixed columns in a saved graph.
struct FixedCols {
    node_gid: &'static str,
    node_vid: &'static str,
    node_type: &'static str,
    node_type_id: &'static str,
    time: &'static str,
    event_id: &'static str,
    src_vid: &'static str,
    dst_vid: &'static str,
    src_gid: &'static str,
    dst_gid: &'static str,
    edge_id: &'static str,
    layer: &'static str,
    layer_id: &'static str,
}

const FIXED_COLS: FixedCols = FixedCols {
    node_gid: NODE_GID_COL,
    node_vid: NODE_VID_COL,
    node_type: TYPE_COL,
    node_type_id: TYPE_ID_COL,
    time: TIME_COL,
    event_id: EVENT_ID_COL,
    src_vid: SRC_VID_COL,
    dst_vid: DST_VID_COL,
    src_gid: SRC_GID_COL,
    dst_gid: DST_GID_COL,
    edge_id: EDGE_COL_ID,
    layer: LAYER_COL,
    layer_id: LAYER_ID_COL,
};

/// The names graphs were saved with before the fixed columns moved to the "_" prefix.
/// We still load them, but never save them.
const LEGACY_FIXED_COLS: FixedCols = FixedCols {
    node_gid: "rap_node_gid",
    node_vid: "rap_node_vid",
    node_type: "rap_node_type",
    node_type_id: "rap_node_type_id",
    time: "rap_time",
    event_id: "rap_secondary_index",
    src_vid: "rap_src_vid",
    dst_vid: "rap_dst_vid",
    src_gid: "rap_src_gid",
    dst_gid: "rap_dst_gid",
    edge_id: "rap_edge_id",
    layer: "rap_layer",
    layer_id: "rap_layer_id",
};

impl FixedCols {
    fn names(&self) -> [&'static str; 13] {
        [
            self.node_gid,
            self.node_vid,
            self.node_type,
            self.node_type_id,
            self.time,
            self.event_id,
            self.src_vid,
            self.dst_vid,
            self.src_gid,
            self.dst_gid,
            self.edge_id,
            self.layer,
            self.layer_id,
        ]
    }

    fn contains(&self, name: &str) -> bool {
        self.names().contains(&name)
    }
}

/// The fixed column names used by the parquet files in `dir`, which are the legacy ones
/// if the graph was saved before the rename.
fn fixed_cols(dir: &Path) -> Result<&'static FixedCols, GraphError> {
    let Some(file) = ls_parquet_files(dir)?.next() else {
        return Ok(&FIXED_COLS);
    };
    let reader = ArrowReaderMetadata::load(&File::open(file)?, Default::default())?;
    let fields = reader.schema().fields();
    let has_current = fields.iter().any(|f| FIXED_COLS.contains(f.name()));
    let has_legacy = fields.iter().any(|f| LEGACY_FIXED_COLS.contains(f.name()));
    if has_legacy && !has_current {
        Ok(&LEGACY_FIXED_COLS)
    } else {
        Ok(&FIXED_COLS)
    }
}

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

fn create_arrow_writer_sink(
    root_dir: &Path,
    schema: SchemaRef,
    file_id: usize,
    filename_num_digits: usize,
    key_value_metadata: Option<Vec<KeyValue>>,
) -> Result<ArrowWriter<File>, GraphError> {
    std::fs::create_dir_all(root_dir)?;

    let writer_properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_key_value_metadata(key_value_metadata)
        .build();

    let filename = format!("{file_id:0filename_num_digits$}.parquet");
    let node_file = File::create(root_dir.join(filename))?;
    Ok(ArrowWriter::try_new(
        node_file,
        schema.clone(),
        Some(writer_properties),
    )?)
}

fn encode_graph_storage_to_parquet<G: GraphView>(
    g: &G,
    path: impl AsRef<Path>,
    graph_type: GraphType,
) -> Result<(), GraphError> {
    let base_dir = path.as_ref();
    let edge_t_file_id = AtomicUsize::new(0);
    let edge_c_file_id = AtomicUsize::new(0);
    let edge_d_file_id = AtomicUsize::new(0);

    encode_edge_tprop(g, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_T_PATH),
            schema.clone(),
            edge_t_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
        )
    })?;
    encode_edge_cprop(g, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_C_PATH),
            schema.clone(),
            edge_c_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
        )
    })?;
    encode_edge_deletions(g, |schema, _chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(EDGES_D_PATH),
            schema.clone(),
            edge_d_file_id.fetch_add(1, Ordering::Relaxed),
            num_digits,
            None,
        )
    })?;
    encode_nodes_tprop(g, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(NODES_T_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
        )
    })?;
    encode_nodes_cprop(g, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(NODES_C_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
        )
    })?;
    encode_graph_tprop(g, |schema, chunk, num_digits| {
        create_arrow_writer_sink(
            &base_dir.join(GRAPH_T_PATH),
            schema.clone(),
            chunk,
            num_digits,
            None,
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
        let cols = fixed_cols(&c_graph_path)?;
        let exclude = vec![cols.time];
        let (c_props, _) = collect_prop_columns(&c_graph_path, &exclude)?;
        let c_props = c_props.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        load_graph_props_from_parquet(
            &graph,
            &c_graph_path,
            cols.time,
            None,
            &[],
            &c_props,
            batch_size,
            None,
        )?;
    }

    let t_graph_path = path.as_ref().join(GRAPH_T_PATH);

    if std::fs::exists(&t_graph_path)? {
        let cols = fixed_cols(&t_graph_path)?;
        let exclude = vec![cols.time, cols.event_id];
        let (t_props, _) = collect_prop_columns(&t_graph_path, &exclude)?;
        let t_props = t_props.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        load_graph_props_from_parquet(
            &graph,
            &t_graph_path,
            cols.time,
            Some(cols.event_id),
            &t_props,
            &[],
            batch_size,
            None,
        )?;
    }

    let c_node_path = path.as_ref().join(NODES_C_PATH);

    if std::fs::exists(&c_node_path)? {
        let cols = fixed_cols(&c_node_path)?;
        let exclude = vec![
            cols.node_gid,
            cols.node_vid,
            cols.node_type,
            cols.node_type_id,
        ];
        let (c_prop_columns, _) = collect_prop_columns(&c_node_path, &exclude)?;
        let c_prop_columns = c_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_node_metadata_from_parquet(
            &graph,
            &c_node_path,
            cols.node_gid,
            None,
            Some(cols.node_type),
            Some(cols.node_vid),
            Some(cols.node_type_id),
            &c_prop_columns,
            None,
            None,
            None,
            batch_size,
            None,
        )?;
    }

    let t_node_path = path.as_ref().join(NODES_T_PATH);

    if std::fs::exists(&t_node_path)? {
        let cols = fixed_cols(&t_node_path)?;
        let exclude = vec![
            cols.node_gid,
            cols.node_vid,
            cols.node_type,
            cols.time,
            cols.event_id,
            cols.layer,
            cols.layer_id,
        ];
        let (t_prop_columns, _) = collect_prop_columns(&t_node_path, &exclude)?;
        let t_prop_columns = t_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_nodes_from_parquet(
            &graph,
            &t_node_path,
            cols.time,
            Some(cols.event_id),
            cols.node_vid,
            None,
            None,
            &t_prop_columns,
            &[],
            None,
            None,
            Some(cols.layer),
            Some(cols.layer_id),
            batch_size,
            false,
            None,
        )?;
    }

    let t_edge_path = path.as_ref().join(EDGES_T_PATH);

    if std::fs::exists(&t_edge_path)? {
        let cols = fixed_cols(&t_edge_path)?;
        let exclude = vec![
            cols.time,
            cols.event_id,
            cols.src_vid,
            cols.src_gid,
            cols.dst_vid,
            cols.dst_gid,
            cols.layer,
            cols.layer_id,
            cols.edge_id,
        ];
        let (t_prop_columns, _) = collect_prop_columns(&t_edge_path, &exclude)?;
        let t_prop_columns = t_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_edges_from_parquet(
            &graph,
            &t_edge_path,
            ColumnNames::new(
                cols.time,
                Some(cols.event_id),
                cols.src_vid,
                cols.dst_vid,
                Some(cols.layer),
            )
            .with_layer_id_col(cols.layer_id)
            .with_edge_id_col(cols.edge_id),
            false,
            &t_prop_columns,
            &[],
            None,
            None,
            batch_size,
            None,
        )?;
    }

    let d_edge_path = path.as_ref().join(EDGES_D_PATH);

    if std::fs::exists(&d_edge_path)? {
        let cols = fixed_cols(&d_edge_path)?;
        load_edge_deletions_from_parquet(
            graph.core_graph(),
            &d_edge_path,
            ColumnNames::new(
                cols.time,
                Some(cols.event_id),
                cols.src_vid,
                cols.dst_vid,
                Some(cols.layer),
            )
            .with_layer_id_col(cols.layer_id)
            .with_edge_id_col(cols.edge_id),
            None,
            false,
            batch_size,
            None,
        )?;
    }

    let c_edge_path = path.as_ref().join(EDGES_C_PATH);

    if std::fs::exists(&c_edge_path)? {
        let cols = fixed_cols(&c_edge_path)?;
        let exclude = vec![
            cols.src_vid,
            cols.src_gid,
            cols.dst_vid,
            cols.dst_gid,
            cols.layer,
            cols.edge_id,
        ];
        let (c_prop_columns, _) = collect_prop_columns(&c_edge_path, &exclude)?;
        let metadata = c_prop_columns
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>();

        load_edge_metadata_from_parquet(
            &graph,
            &c_edge_path,
            cols.src_vid,
            cols.dst_vid,
            &metadata,
            None,
            None,
            Some(cols.layer),
            batch_size,
            None,
            false,
        )?;
    }

    Ok(graph)
}

pub fn decode_graph_metadata(
    path: &impl GraphPaths,
) -> Result<Vec<(String, Option<Prop>)>, GraphError> {
    let c_graph_path = path.graph_path()?.join(GRAPH_C_PATH);
    let exclude = vec![fixed_cols(&c_graph_path)?.time];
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
