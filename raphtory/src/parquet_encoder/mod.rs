use crate::{
    db::api::state::ops::GraphView, errors::GraphError, parquet_encoder::model::get_id_type,
    prelude::*,
};
use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use arrow_json::{reader::Decoder, ReaderBuilder};
use itertools::Itertools;
use model::ParquetTEdge;
use raphtory_api::core::entities::{
    properties::{meta::PropMapper, prop::arrow_dtype_from_prop_type},
    GidType,
};
use rayon::{prelude::*, ThreadPool, ThreadPoolBuilder};
use serde::Serialize;
use std::{iter, ops::Range, sync::LazyLock};

mod edges;
mod model;
mod nodes;

mod graph;

pub(crate) use edges::{
    edge_cprop_schema, edge_metadata_rows, edge_tprop_schema, edge_update_rows, encode_edge_cprop,
    encode_edge_deletions, encode_edge_tprop,
};
pub(crate) use graph::{encode_graph_cprop, encode_graph_tprop};
pub(crate) use nodes::{
    encode_nodes_cprop, encode_nodes_tprop, node_cprop_schema, node_metadata_rows,
    node_tprop_schema, node_update_rows,
};

// IMPORTANT: All fixed internal column names we use must start with "_",
// as defined in [`raphtory_api::core::entities::properties::meta::RESERVED_PROP_PREFIX`],
// but not with "_ui_" ([`raphtory_api::core::entities::properties::meta::UI_PROP_PREFIX`]),
// which properties are allowed to use
pub(crate) const ROW_GROUP_SIZE: usize = 100_000;
pub const NODE_GID_COL: &str = "_node_id";
pub const NODE_VID_COL: &str = "_node_vid";
pub const TYPE_COL: &str = "_node_type";
pub const TYPE_ID_COL: &str = "_node_type_id";
pub const TIME_COL: &str = "_timestamp";
pub const EVENT_ID_COL: &str = "_event_id";
pub const SRC_VID_COL: &str = "_src_node_vid";
pub const DST_VID_COL: &str = "_dst_node_vid";
pub const SRC_GID_COL: &str = "_src_node_id";
pub const DST_GID_COL: &str = "_dst_node_id";
pub const EDGE_COL_ID: &str = "_edge_id";
pub const LAYER_COL: &str = "_layer";
pub const LAYER_ID_COL: &str = "_layer_id";

pub trait RecordBatchSink {
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), GraphError>;
    fn finish(self) -> Result<(), GraphError>
    where
        Self: Sized;
}

pub(crate) fn run_encode<G: GraphView, S: RecordBatchSink>(
    g: &G,
    meta: &PropMapper,
    size: usize,
    make_sink_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
    default_fields_fn: impl Fn(&DataType) -> Vec<Field>,
    encode_fn: impl Fn(Range<usize>, &G, &mut Decoder, &mut S) -> Result<(), GraphError> + Sync,
) -> Result<(), GraphError> {
    let schema = derive_schema(meta, g.id_type(), default_fields_fn)?;

    if size > 0 {
        let chunk_size = (size / rayon::current_num_threads()).max(128);
        let iter = (0..size).into_par_iter().step_by(chunk_size);

        let num_digits = iter.len().to_string().len();

        iter.enumerate().try_for_each(|(chunk, first)| {
            let items = first..(first + chunk_size).min(size);

            let mut sink = make_sink_fn(schema.clone(), chunk, num_digits)?;
            let mut decoder = ReaderBuilder::new(schema.clone()).build_decoder()?;

            encode_fn(items, g, &mut decoder, &mut sink)?;

            sink.finish()?;
            Ok::<_, GraphError>(())
        })?;
    }
    Ok(())
}

/// Encodes `rows` into record batches of `schema`, up to [`ROW_GROUP_SIZE`] rows each. A batch is
/// only built when the iterator reaches it.
pub(crate) fn encode_rows<T: Serialize>(
    schema: SchemaRef,
    mut rows: impl Iterator<Item = T>,
) -> Result<impl Iterator<Item = Result<RecordBatch, GraphError>>, GraphError> {
    // with strict mode off, row fields that aren't in `schema` are skipped, so a schema without
    // some of the columns (as in the export) means those columns are never built
    let mut decoder = ReaderBuilder::new(schema)
        .with_strict_mode(false)
        .build_decoder()?;
    Ok(iter::from_fn(move || {
        let chunk: Vec<T> = rows.by_ref().take(ROW_GROUP_SIZE).collect();
        if chunk.is_empty() {
            return None;
        }
        // a chunk with rows always makes a batch
        let batch = decoder.serialize(&chunk).and_then(|()| decoder.flush());
        batch.map_err(GraphError::from).transpose()
    }))
}

/// Encodes each chunk of `rows` into batches of `schema`, sent to the chunk's own sink.
pub(crate) fn encode_row_chunks<T, I, S>(
    schema: SchemaRef,
    rows: impl ParallelIterator<Item = (usize, I)>,
    make_sink_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
) -> Result<(), GraphError>
where
    T: Serialize,
    I: Iterator<Item = T>,
    S: RecordBatchSink,
{
    let num_digits = 8;
    rows.try_for_each(|(chunk, rows)| {
        let mut sink = make_sink_fn(schema.clone(), chunk, num_digits)?;
        for batch in encode_rows(schema.clone(), rows)? {
            sink.send_batch(batch?)?;
        }
        sink.finish()
    })
}

pub(crate) fn derive_schema(
    prop_meta: &PropMapper,
    id_type: Option<GidType>,
    default_fields_fn: impl Fn(&DataType) -> Vec<Field>,
) -> Result<SchemaRef, GraphError> {
    let fields = arrow_fields(prop_meta);
    let id_type = get_id_type(id_type);

    let make_schema = |id_type: DataType, prop_columns: Vec<Field>| {
        let default_fields = default_fields_fn(&id_type);

        Schema::new(
            default_fields
                .into_iter()
                .chain(prop_columns)
                .collect::<Vec<_>>(),
        )
        .into()
    };

    let schema = if let Ok(id_type) = id_type {
        make_schema(id_type, fields)
    } else {
        make_schema(DataType::UInt64, fields)
    };

    Ok(schema)
}

fn arrow_fields(meta: &PropMapper) -> Vec<Field> {
    meta.keys()
        .iter()
        .zip(meta.ids())
        .filter_map(|(name, prop_id)| {
            meta.get_dtype(prop_id)
                .map(move |prop_type| (name, prop_type))
        })
        .map(|(name, prop_type)| {
            let d_type = arrow_dtype_from_prop_type(&prop_type);
            Field::new(name, d_type, true)
        })
        .collect()
}

pub(crate) static ENCODE_POOL: LazyLock<ThreadPool> = LazyLock::new(|| {
    ThreadPoolBuilder::new()
        .thread_name(|idx| format!("PS Encode Thread-{idx}"))
        .build()
        .unwrap()
});
