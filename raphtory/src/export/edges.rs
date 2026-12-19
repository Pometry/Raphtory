use super::{
    encode_chunks, exported_columns_idx, lazy_chunks, schema_for_export, select_columns,
    ArrowExportTable,
};
use crate::{
    db::graph::edges::{EdgeItem, Edges},
    errors::GraphError,
    parquet_encoder::{
        edge_cprop_fixed_fields, edge_cprop_schema, edge_metadata_rows, edge_tprop_fixed_fields,
        edge_tprop_schema, edge_update_rows, DST_VID_COL, EDGE_COL_ID, LAYER_ID_COL, SRC_GID_COL,
        SRC_VID_COL,
    },
    prelude::GraphViewOps,
};
use itertools::Itertools;
use rayon::prelude::*;
use std::ops::Deref;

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

    let encoded_schema = schema_for_export(edge_tprop_schema(graph)?, convert_datetime)?;
    let num_fixed =
        edge_tprop_fixed_fields(encoded_schema.field_with_name(SRC_GID_COL)?.data_type()).len();
    let columns = exported_columns_idx(&encoded_schema, num_fixed, &EDGE_INTERNAL_COLS);

    // get read locks on the mappers once
    let cols = graph.edge_meta().temporal_prop_mapper().all_keys();
    let layers = graph.edge_meta().layer_meta().all_keys();
    let prop_ids = graph.edge_visible_temporal_prop_ids().collect_vec();
    let (cols, layers, prop_ids) = (cols.deref(), layers.deref(), prop_ids.deref());
    let chunks = lazy_chunks(edges.iter()).map(move |(chunk, edges)| {
        let rows = edge_update_rows(edges, latest_only, cols, layers, prop_ids);
        (chunk, rows)
    });
    let batches = encode_chunks(&encoded_schema, chunks)?;
    select_columns(&encoded_schema, batches, &columns)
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

    let encoded_schema = schema_for_export(edge_cprop_schema(graph)?, false)?;
    let num_fixed =
        edge_cprop_fixed_fields(encoded_schema.field_with_name(SRC_GID_COL)?.data_type()).len();
    let columns = exported_columns_idx(&encoded_schema, num_fixed, &EDGE_INTERNAL_COLS);

    // get read locks on the mappers once
    let cols = graph.edge_meta().metadata_mapper().all_keys();
    let layers = graph.edge_meta().layer_meta().all_keys();
    let metadata_ids = graph.edge_visible_metadata_ids().collect_vec();
    let (cols, layers, metadata_ids) = (cols.deref(), layers.deref(), metadata_ids.deref());
    let chunks = lazy_chunks(edges.iter()).map(move |(chunk, edges)| {
        let rows = edge_metadata_rows(edges, cols, layers, metadata_ids);
        (chunk, rows)
    });
    let batches = encode_chunks(&encoded_schema, chunks)?;
    select_columns(&encoded_schema, batches, &columns)
}
