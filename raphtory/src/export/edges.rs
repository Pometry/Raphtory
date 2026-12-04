use super::{
    exported_columns_idx, lazy_chunks, schema_without_string_views, select_and_cast_columns,
    ArrowExportTable, ChunkCollector,
};
use crate::{
    db::graph::edges::{EdgeItem, Edges},
    errors::GraphError,
    parquet_encoder::{
        edge_cprop_fixed_fields, edge_cprop_schema, edge_tprop_fixed_fields, edge_tprop_schema,
        encode_edge_metadata, encode_edge_rows, DST_VID_COL, EDGE_COL_ID, LAYER_ID_COL,
        SRC_GID_COL, SRC_VID_COL,
    },
    prelude::GraphViewOps,
};

/// The internal ids among the edge encoders' fixed columns, which the exported tables leave out.
const EDGE_INTERNAL_COLS: [&str; 4] = [SRC_VID_COL, DST_VID_COL, EDGE_COL_ID, LAYER_ID_COL];

/// Builds the edge update table of `edges`: one row per update of each edge. With `latest_only`,
/// only the updates that hold the latest value of a property are kept, each with only those
/// properties.
///
/// The columns are the edge encoder's fixed columns, without the internal node, edge and layer
/// ids, followed by one column per temporal property visible in the view. The time column holds
/// epoch milliseconds, or UTC datetimes when `convert_datetime` is set.
pub fn edge_updates<'graph, G, K>(
    edges: &Edges<'graph, G, K>,
    latest_only: bool,
    convert_datetime: bool,
) -> Result<ArrowExportTable, GraphError>
where
    G: GraphViewOps<'graph>,
    K: EdgeItem,
{
    let graph = &edges.base_graph;

    let encoded_schema = schema_without_string_views(edge_tprop_schema(graph)?);
    let num_fixed =
        edge_tprop_fixed_fields(encoded_schema.field_with_name(SRC_GID_COL)?.data_type()).len();
    let columns = exported_columns_idx(&encoded_schema, num_fixed, &EDGE_INTERNAL_COLS);

    let collector = ChunkCollector::default();
    encode_edge_rows(
        graph,
        encoded_schema.clone(),
        lazy_chunks(edges.iter()),
        latest_only,
        |_, chunk, _| Ok(collector.sink(chunk)),
    )?;
    select_and_cast_columns(
        &encoded_schema,
        collector.into_batches(),
        &columns,
        convert_datetime,
    )
}

/// Builds the edge metadata table of `edges`: one row per layer of each edge, in the order of the
/// collection.
///
/// The columns are the edge metadata encoder's fixed columns, without the internal node and edge
/// ids, followed by one column per metadata key visible in the view.
pub fn edge_metadata<'graph, G, K>(
    edges: &Edges<'graph, G, K>,
) -> Result<ArrowExportTable, GraphError>
where
    G: GraphViewOps<'graph>,
    K: EdgeItem,
{
    let graph = &edges.base_graph;

    let encoded_schema = schema_without_string_views(edge_cprop_schema(graph)?);
    let num_fixed =
        edge_cprop_fixed_fields(encoded_schema.field_with_name(SRC_GID_COL)?.data_type()).len();
    let columns = exported_columns_idx(&encoded_schema, num_fixed, &EDGE_INTERNAL_COLS);

    let collector = ChunkCollector::default();
    encode_edge_metadata(
        graph,
        encoded_schema.clone(),
        lazy_chunks(edges.iter()),
        |_, chunk, _| Ok(collector.sink(chunk)),
    )?;
    select_and_cast_columns(&encoded_schema, collector.into_batches(), &columns, false)
}
