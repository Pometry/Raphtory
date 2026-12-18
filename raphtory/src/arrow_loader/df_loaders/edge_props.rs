#[cfg(feature = "progress")]
use crate::arrow_loader::df_loaders::build_progress_bar;
#[cfg(feature = "progress")]
use kdam::BarExt;

use crate::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::{edges::ColumnNames, process_shared_properties},
        layer_col::lift_layer_col,
        node_col::NodeCol,
        prop_handler::*,
        LOAD_POOL,
    },
    core::entities::nodes::node_ref::AsNodeRef,
    db::api::view::StaticGraphViewOps,
    errors::{into_graph_err, GraphError, LoadError},
    prelude::*,
};
use arrow::{array::AsArray, datatypes::UInt64Type};
use bytemuck::checked::cast_slice_mut;
use db4_graph::{TemporalGraph, WriteLockedGraph};
use itertools::izip;
use raphtory_api::{
    atomic_extra::atomic_usize_from_mut_slice,
    core::entities::{properties::prop::AsPropRef, LayerId, EID},
};
use raphtory_core::entities::VID;
use raphtory_storage::mutation::addition_ops::{GraphMutationOps, InternalAdditionOps};
use rayon::prelude::*;
use std::{
    cell::LazyCell,
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
};
use storage::{
    api::{edges::EdgeSegmentOps, nodes::NodeSegmentOps},
    pages::locked::{edges::LockedEdgeSegment, nodes::WriteLockedNodeSegment},
    Extension,
};
use tracing::error;

#[allow(clippy::too_many_arguments)]
pub fn load_edges_metadata_from_df<G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps>(
    df_view: DFView<impl IntoIterator<Item = Result<DFChunk, GraphError>>>,
    column_names: ColumnNames,
    resolve_nodes: bool,
    metadata: &[&str],
    shared_metadata: Option<&HashMap<String, Prop>>,
    layer: Option<&str>,
    graph: &G,
) -> Result<(), GraphError> {
    if df_view.is_empty() {
        return Ok(());
    }

    let graph = graph.mutable()?;

    let ColumnNames {
        src,
        dst,
        layer_col,
        layer_id_col,
        ..
    } = column_names;

    let metadata_indices = metadata
        .iter()
        .map(|name| df_view.get_index(name))
        .collect::<Result<Vec<_>, GraphError>>()?;

    let src_index = df_view.get_index(src)?;
    let dst_index = df_view.get_index(dst)?;
    let layer_id_index = layer_id_col.and_then(|name| df_view.get_index_opt(name));
    let layer_index = layer_col.map(|name| df_view.get_index(name)).transpose()?;

    let shared_metadata = process_shared_properties(shared_metadata, |key, dtype| {
        graph
            .resolve_edge_property(key, dtype, true)
            .map_err(into_graph_err)
    })?;
    // resolved outside the chunk's columns, marked separately below
    let shared_metadata_ids: Vec<usize> = shared_metadata.iter().map(|(id, _)| *id).collect();

    #[cfg(feature = "progress")]
    let mut pb = build_progress_bar("Loading edges metadata".to_string(), df_view.num_rows)?;

    let mut src_col_resolved: Vec<VID> = vec![];
    let mut dst_col_resolved: Vec<VID> = vec![];
    let mut eid_col_resolved: Vec<EID> = vec![];

    // held for the whole load
    let mut write_locked_graph = graph.write_lock().map_err(into_graph_err)?;
    write_locked_graph.graph.next_event_id();
    let mut meta_presence = graph
        .edge_meta()
        .metadata_mapper()
        .write_locked_layer_presence();

    for chunk in df_view.chunks {
        let df = chunk?;
        let metadata_cols =
            combine_properties_arrow(metadata, &metadata_indices, &df, |key, dtype| {
                graph
                    .resolve_edge_property(key, dtype, true)
                    .map_err(into_graph_err)
            })?;
        // validate src and dst columns
        let src_col = df.node_col(src_index)?;
        let dst_col = df.node_col(dst_index)?;
        if resolve_nodes {
            src_col.validate(graph, LoadError::InvalidSrcError)?;
            dst_col.validate(graph, LoadError::InvalidDstError)?;
        }
        let layer = lift_layer_col(layer, layer_index, &df)?;
        let layer_id_values = layer_id_index
            .map(|idx| {
                df.chunk[idx]
                    .as_primitive_opt::<UInt64Type>()
                    .ok_or_else(|| LoadError::InvalidLayerType(df.chunk[idx].data_type().clone()))
                    .map(|array| array.values().as_ref())
            })
            .transpose()?;
        let (layer_col_resolved, distinct_layers) =
            layer.resolve_layer(layer_id_values, graph, false)?;

        // mark this chunk's (layer, prop) presence once
        mark_chunk_metadata_presence(
            &mut meta_presence,
            Some(&layer_col_resolved),
            &distinct_layers,
            &metadata_cols,
            &shared_metadata_ids,
        );

        // Metadata can only be attached to an edge that exists, so its endpoints must exist too:
        // look the ids up, never create them. Resolving the whole chunk before taking the write
        // lock means a row naming an unknown node fails before the graph is touched.
        let (src_vids, dst_vids) = lookup_node_vids(
            graph,
            src_index,
            dst_index,
            &mut src_col_resolved,
            &mut dst_col_resolved,
            resolve_nodes,
            &df,
            &src_col,
            &dst_col,
        )?;

        eid_col_resolved.resize_with(df.len(), Default::default);
        let eid_col_shared = atomic_usize_from_mut_slice(cast_slice_mut(&mut eid_col_resolved));

        let WriteLockedGraph { nodes, .. } = &mut write_locked_graph;

        // Find the edge id of every row
        nodes.par_iter_mut().try_for_each(|locked_page| {
            // Zip all columns for iteration.
            let zip = izip!(src_vids.iter(), dst_vids.iter());
            add_and_resolve_outbound_edges(&eid_col_shared, locked_page, zip)?;
            Ok::<_, GraphError>(())
        })?;

        write_locked_graph.edges.par_iter_mut().for_each(|shard| {
            let zip = izip!(
                src_vids.iter(),
                dst_vids.iter(),
                eid_col_resolved.iter(),
                layer_col_resolved.iter(),
            );
            update_edge_metadata(&shared_metadata, &metadata_cols, shard, zip);
        });

        #[cfg(feature = "progress")]
        let _ = pb.update(df.len());
    }
    Ok::<_, GraphError>(())
}

#[allow(clippy::too_many_arguments)]
pub fn load_edges_metadata_from_df_prefetch<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps,
>(
    df_view: DFView<impl Iterator<Item = Result<DFChunk, GraphError>> + Send>,
    column_names: ColumnNames,
    resolve_nodes: bool,
    metadata: &[&str],
    shared_metadata: Option<&HashMap<String, Prop>>,
    layer: Option<&str>,
    graph: &G,
) -> Result<(), GraphError> {
    let DFView {
        names,
        chunks,
        num_rows,
    } = df_view;
    let mut result: Result<(), GraphError> = Ok(());
    LOAD_POOL.in_place_scope(|s| {
        let (sender, rx) = mpsc::sync_channel(2);

        let df_view_prefetch = DFView {
            names,
            chunks: rx,
            num_rows,
        };
        let result = &mut result;

        s.spawn(move |_| {
            *result = load_edges_metadata_from_df(
                        df_view_prefetch,
                        column_names,
                        resolve_nodes,
                        metadata,
                        shared_metadata,
                        layer,
                        graph,
                    );
        });

        for chunk in chunks {
            let is_err = chunk.is_err();
            if let Err(e) = sender.send(chunk) {
                error!("Error pre-fetching chunk for loading edges, possibly receiver has been dropped {e}");
                break;
            }
            if is_err {
                break;
            }
        }
    });

    result
}

/// Resolve the `src` and `dst` columns of a chunk to VIDs without creating any node.
///
/// With `resolve_nodes` the columns hold node ids and every one of them must already be in the
/// graph; the first that is not fails the load with `GraphError::NodeMissingError`, naming it.
/// Without it the columns hold VIDs written by our own parquet encoder and are used as they are.
#[allow(clippy::too_many_arguments)]
fn lookup_node_vids<'a: 'c, 'b: 'c, 'c>(
    graph: &TemporalGraph,
    src_index: usize,
    dst_index: usize,
    src_col_resolved: &'a mut Vec<VID>,
    dst_col_resolved: &'a mut Vec<VID>,
    resolve_nodes: bool,
    df: &'b DFChunk,
    src_col: &'a NodeCol,
    dst_col: &'a NodeCol,
) -> Result<(&'c [VID], &'c [VID]), GraphError> {
    if resolve_nodes {
        src_col_resolved.resize(src_col.len(), VID::default());
        dst_col_resolved.resize(src_col.len(), VID::default());
        for (col, resolved) in [
            (src_col, &mut *src_col_resolved),
            (dst_col, &mut *dst_col_resolved),
        ] {
            col.par_iter()
                .zip_eq(resolved.par_iter_mut())
                .try_for_each(|(gid, vid)| {
                    *vid = graph
                        .resolve_node_ref(gid.as_node_ref())
                        .ok_or_else(|| GraphError::NodeMissingError(gid.into()))?;
                    Ok::<(), GraphError>(())
                })?;
        }
        Ok((src_col_resolved.as_slice(), dst_col_resolved.as_slice()))
    } else {
        let srcs = df.chunk[src_index]
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| LoadError::InvalidNodeIdType(df.chunk[src_index].data_type().clone()))?
            .values()
            .as_ref();
        let dsts = df.chunk[dst_index]
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| LoadError::InvalidNodeIdType(df.chunk[dst_index].data_type().clone()))?
            .values()
            .as_ref();
        Ok((bytemuck::cast_slice(srcs), bytemuck::cast_slice(dsts)))
    }
}

#[inline(never)]
fn add_and_resolve_outbound_edges<'a, NS: NodeSegmentOps<Extension = Extension>>(
    eid_col_shared: &&mut [AtomicUsize],
    locked_page: &mut WriteLockedNodeSegment<'_, NS>,
    zip: impl Iterator<Item = (&'a VID, &'a VID)>,
) -> Result<(), LoadError> {
    let writer = locked_page.writer();
    for (row, (src, dst)) in zip.enumerate() {
        if let Some(src_pos) = writer.resolve_pos(*src) {
            // find the original EID in the static graph if it exists
            // otherwise create a new one
            if let Some(edge_id) = writer.get_out_edge(src_pos, *dst, LayerId(0)) {
                eid_col_shared[row].store(edge_id.0, Ordering::Relaxed);
            } else {
                return Err(LoadError::MissingEdgeError(*src, *dst));
            };
        }
    }
    Ok(())
}

#[inline(never)]
fn update_edge_metadata<'a, ES: EdgeSegmentOps<Extension = Extension>>(
    shared_metadata: &[(usize, Prop)],
    metadata_cols: &PropCols,
    shard: &mut LockedEdgeSegment<'_, ES>,
    zip: impl Iterator<Item = (&'a VID, &'a VID, &'a EID, &'a usize)>,
) {
    let mut c_props = Vec::new();
    let resolver = shard.resolver();
    let mut writer = LazyCell::new(|| shard.writer());
    for (row, (src, dst, eid, layer)) in zip.enumerate() {
        if let Some(eid_pos) = resolver(*eid) {
            c_props.clear();
            c_props.extend(metadata_cols.iter_row(row));
            c_props.extend(
                shared_metadata
                    .iter()
                    .map(|(id, prop)| (*id, prop.as_prop_ref())),
            );

            writer.update_c_props(eid_pos, *src, *dst, LayerId(*layer), c_props.drain(..));
        }
    }
}
