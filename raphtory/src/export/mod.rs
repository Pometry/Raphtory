//! Export of graph data as Arrow tables: update tables with one row per update, and metadata
//! tables with one row per entity.
//!
//! Each table starts with a few fixed columns, followed by one column per property. A row leaves
//! a property's cell empty when it has no value for that property.

mod edges;
mod nodes;

pub use edges::{edge_metadata, edge_updates};
pub use nodes::{node_metadata, node_updates, path_node_metadata, path_node_updates};

use crate::{
    errors::GraphError,
    parquet_encoder::{RecordBatchSink, ROW_GROUP_SIZE, TIME_COL},
};
use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
};
use parking_lot::Mutex;
use rayon::prelude::*;
use std::{iter, sync::Arc, vec};

/// An Arrow table: a schema and the record batches that follow it.
#[derive(Debug, Clone)]
pub struct ArrowExportTable {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// The type of the time column when times are converted to datetimes.
fn datetime_type() -> DataType {
    DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
}

/// `data_type` with every string view in it, nested ones included, replaced by a string.
///
/// pyarrow has no take, filter or sort kernels for string views at the moment, so pandas and
/// pyarrow can't filter, sort or even print a table that has them.
fn datatype_without_string_views(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View => DataType::Utf8,
        DataType::LargeList(field) => DataType::LargeList(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(datatype_without_string_views(field.data_type())),
        )),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(datatype_without_string_views(field.data_type()))
                })
                .collect(),
        ),
        data_type => data_type.clone(),
    }
}

/// The schema the export encodes `schema`'s rows with. Every string view in it becomes a string,
/// because string views don't interact well with pandas in Python since the column dtypes are
/// backed by arrow. When `convert_datetime` is set, the time column holds UTC datetimes, which the
/// encoder builds straight from the epoch milliseconds.
fn schema_for_export(schema: SchemaRef, convert_datetime: bool) -> Result<SchemaRef, GraphError> {
    let mut fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| {
            field
                .as_ref()
                .clone()
                .with_data_type(datatype_without_string_views(field.data_type()))
        })
        .collect();
    if convert_datetime {
        let time = schema.index_of(TIME_COL)?;
        fields[time].set_data_type(datetime_type());
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// The columns of the encoder schema `encoded_schema` to export: its first `num_fixed` columns
/// without the `internal_excluded` ones, followed by all of its property columns, so
/// `encoded_schema` should hold only the property columns to export.
fn exported_columns_idx(
    encoded_schema: &Schema,
    num_fixed: usize,
    internal_excluded: &[&str],
) -> Vec<usize> {
    (0..encoded_schema.fields().len())
        .filter(|&i| {
            let is_property = i >= num_fixed;
            is_property || !internal_excluded.contains(&encoded_schema.field(i).name().as_str())
        })
        .collect()
}

/// Keeps the columns at `indices` of `batches`, which follow the encoder schema `encoded_schema`.
fn select_columns(
    encoded_schema: &Schema,
    batches: Vec<RecordBatch>,
    indices: &[usize],
) -> Result<ArrowExportTable, GraphError> {
    let schema = Arc::new(encoded_schema.project(indices)?);
    let batches = batches
        .into_iter()
        .map(|batch| {
            let columns = indices.iter().map(|&i| batch.column(i).clone()).collect();
            Ok(RecordBatch::try_new(schema.clone(), columns)?)
        })
        .collect::<Result<_, GraphError>>()?;
    Ok(ArrowExportTable { schema, batches })
}

/// Splits `items` into chunks of up to [`ROW_GROUP_SIZE`] for parallel encoding. At most one chunk
/// per thread is in memory. Chunks are numbered in the order of `items`, so rows come out in that
/// same order.
fn lazy_chunks<T: Send>(
    mut items: impl Iterator<Item = T> + Send,
) -> impl ParallelIterator<Item = (usize, vec::IntoIter<T>)> {
    iter::from_fn(move || {
        let chunk: Vec<T> = items.by_ref().take(ROW_GROUP_SIZE).collect();
        (!chunk.is_empty()).then(|| chunk.into_iter())
    })
    .enumerate() // we enumerate because par_bridge loses ordering
    .par_bridge()
    // par_bridge should be fine performance-wise because these chunks get encoded,
    // which is a heavy operation, so we don't expect contention when parallelizing the iterator
}

/// Gathers the batches an encoder produces, keeping each chunk's batches together so they can be
/// returned in chunk order.
#[derive(Default)]
struct ChunkCollector {
    chunks: Mutex<Vec<(usize, Vec<RecordBatch>)>>,
}

impl ChunkCollector {
    fn sink(&self, chunk: usize) -> ChunkSink<'_> {
        ChunkSink {
            chunk,
            batches: vec![],
            collector: self,
        }
    }

    fn into_batches(self) -> Vec<RecordBatch> {
        let mut chunks = self.chunks.into_inner();
        chunks.sort_unstable_by_key(|(chunk, _)| *chunk);
        chunks
            .into_iter()
            .flat_map(|(_, batches)| batches)
            .collect()
    }
}

struct ChunkSink<'a> {
    chunk: usize,
    batches: Vec<RecordBatch>,
    collector: &'a ChunkCollector,
}

impl RecordBatchSink for ChunkSink<'_> {
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), GraphError> {
        self.batches.push(batch);
        Ok(())
    }

    fn finish(self) -> Result<(), GraphError> {
        self.collector
            .chunks
            .lock()
            .push((self.chunk, self.batches));
        Ok(())
    }
}
