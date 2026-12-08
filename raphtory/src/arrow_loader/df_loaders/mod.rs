use crate::{
    arrow_loader::{
        dataframe::{DFChunk, DFView, SecondaryIndexCol},
        df_loaders::edges::ColumnNames,
        node_col::NodeCol,
        prop_handler::*,
    },
    db::api::view::StaticGraphViewOps,
    errors::{into_graph_err, GraphError},
    prelude::*,
};
use dashmap::SharedValue;
use db4_graph::TemporalGraph;
#[cfg(feature = "progress")]
use kdam::{Bar, BarBuilder, BarExt};
use raphtory_api::{
    core::{
        entities::properties::prop::PropType,
        storage::{dict_mapper::MaybeNew, timeindex::EventTime, FxDashMap},
    },
    ArcRwLockWriteGuard,
};
use raphtory_core::entities::{GidRef, VID};
use raphtory_storage::{
    durability_ops::DurabilityOps,
    mutation::addition_ops::{
        GraphMutationOps, InternalAdditionOps, MetadataMutationOps, PropertyMutationOps,
    },
};
use rayon::prelude::*;
use std::{
    collections::HashMap,
    hash::BuildHasher,
    sync::atomic::{AtomicUsize, Ordering},
};
use storage::{
    pages::resolve_pos,
    segments::{graph_prop::segment::MemGraphPropSegment, node::segment::MemNodeSegment},
};

pub mod edge_props;
pub mod edges;
pub mod nodes;

pub(crate) mod cache;

#[cfg(feature = "progress")]
fn progress_bars_enabled() -> bool {
    std::env::var("RAPHTORY_PROGRESS_BARS_ENABLED")
        .ok()
        .and_then(|value| {
            let value = value.trim().to_ascii_lowercase();
            match value.as_str() {
                "false" | "0" => Some(false),
                "true" | "1" => Some(true),
                _ => None,
            }
        })
        .unwrap_or(true)
}

#[cfg(feature = "progress")]
fn build_progress_bar(des: String, num_rows: Option<usize>) -> Result<Bar, GraphError> {
    let mut bar_builder = BarBuilder::default()
        .desc(des)
        .animation(kdam::Animation::FillUp)
        .unit_scale(true);

    if let Some(num_rows) = num_rows {
        bar_builder = bar_builder.total(num_rows);
    }

    if !progress_bars_enabled() || num_rows.is_some_and(|num_rows| num_rows < 10_000) {
        bar_builder = bar_builder.disable(true);
    }

    bar_builder.build().map_err(|_| GraphError::TqdmError)
}

fn process_shared_properties(
    props: Option<&HashMap<String, Prop>>,
    resolver: impl Fn(&str, PropType) -> Result<MaybeNew<usize>, GraphError>,
) -> Result<Vec<(usize, Prop)>, GraphError> {
    match props {
        None => Ok(vec![]),
        Some(props) => props
            .iter()
            .map(|(key, prop)| Ok((resolver(key, prop.dtype())?.inner(), prop.clone())))
            .collect(),
    }
}

#[cfg(any(feature = "io", feature = "python"))]
pub(crate) fn load_edge_deletions_from_df_prefetch<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps + DeletionOps,
>(
    df_view: DFView<impl Iterator<Item = Result<DFChunk, GraphError>> + Send>,
    column_names: ColumnNames,
    resolve_nodes: bool,
    layer: Option<&str>,
    graph: &G,
) -> Result<(), GraphError> {
    edges::load_edges_from_df_prefetch(
        df_view,
        column_names,
        resolve_nodes,
        &[],
        &[],
        None,
        layer,
        graph,
        true,
    )
}

pub(crate) fn load_edge_deletions_from_df<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps + DeletionOps,
>(
    df_view: DFView<impl Iterator<Item = Result<DFChunk, GraphError>>>,
    column_names: ColumnNames,
    resolve_nodes: bool,
    layer: Option<&str>,
    graph: &G,
) -> Result<(), GraphError> {
    edges::load_edges_from_df(
        df_view,
        column_names,
        resolve_nodes,
        &[],
        &[],
        None,
        layer,
        graph,
        true,
    )
}

#[cfg(any(feature = "io", feature = "python"))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn load_edges_props_from_df_prefetch<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps,
>(
    df_view: DFView<impl Iterator<Item = Result<DFChunk, GraphError>> + Send>,
    src: &str,
    dst: &str,
    metadata: &[&str],
    shared_metadata: Option<&HashMap<String, Prop>>,
    layer: Option<&str>,
    layer_col: Option<&str>,
    graph: &G,
    resolve_nodes: bool,
) -> Result<(), GraphError> {
    edge_props::load_edges_metadata_from_df_prefetch(
        df_view,
        ColumnNames::new("", None, src, dst, layer_col),
        resolve_nodes,
        metadata,
        shared_metadata,
        layer,
        graph,
    )
}

pub(crate) fn load_graph_props_from_df<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps,
>(
    df_view: DFView<impl Iterator<Item = Result<DFChunk, GraphError>>>,
    time: &str,
    secondary_index: Option<&str>,
    properties: Option<&[&str]>,
    metadata: Option<&[&str]>,
    graph: &G,
) -> Result<(), GraphError> {
    if df_view.is_empty() {
        return Ok(());
    }
    let graph = graph.mutable()?;
    let properties = properties.unwrap_or(&[]);
    let metadata = metadata.unwrap_or(&[]);

    let properties_indices = properties
        .iter()
        .map(|name| df_view.get_index(name))
        .collect::<Result<Vec<_>, GraphError>>()?;
    let metadata_indices = metadata
        .iter()
        .map(|name| df_view.get_index(name))
        .collect::<Result<Vec<_>, GraphError>>()?;

    let time_index = df_view.get_index(time)?;
    let secondary_index_index = secondary_index
        .map(|col| df_view.get_index(col))
        .transpose()?;

    #[cfg(feature = "progress")]
    let mut pb = build_progress_bar("Loading graph properties".to_string(), df_view.num_rows)?;
    // Graph properties are written as regular updates, not bulk loaded.
    let _transaction_manager = graph.transaction_manager()?;
    let layer_id = MemGraphPropSegment::DEFAULT_LAYER;

    for chunk in df_view.chunks {
        let df = chunk?;
        let prop_cols =
            combine_properties_arrow(properties, &properties_indices, &df, |key, dtype| {
                graph
                    .resolve_graph_property(key, dtype, false)
                    .map_err(into_graph_err)
            })?;
        let metadata_cols =
            combine_properties_arrow(metadata, &metadata_indices, &df, |key, dtype| {
                graph
                    .resolve_graph_property(key, dtype, true)
                    .map_err(into_graph_err)
            })?;
        // the rows below write with ids resolved here, without going through validation
        mark_chunk_prop_presence(
            &mut graph
                .graph_props_meta()
                .temporal_prop_mapper()
                .write_locked_layer_presence(),
            &mut graph
                .graph_props_meta()
                .metadata_mapper()
                .write_locked_layer_presence(),
            None,
            &[MemGraphPropSegment::DEFAULT_LAYER],
            &prop_cols,
            &metadata_cols,
            &[],
        );
        let time_col = df.time_col(time_index)?;

        // Load the secondary index column if it exists, otherwise generate from start_id.
        let secondary_index_col = match secondary_index_index {
            Some(col_index) => {
                // Move the event_id one above the ingested secondary indices.
                let col = df.secondary_index_col(col_index)?;
                graph.set_max_event_id(col.max().saturating_add(1));
                col
            }
            None => {
                let start_id = graph.reserve_event_ids(df.len());
                SecondaryIndexCol::new_from_range(start_id, start_id + df.len())
            }
        };

        let mut writer = graph.atomic_update_graph_props();
        time_col
            .iter()
            .zip(secondary_index_col.iter())
            .zip(prop_cols.rows())
            .zip(metadata_cols.rows())
            .for_each(|(((time, secondary_index), t_props), c_props)| {
                let t = EventTime(time, secondary_index);
                let mut t_props = t_props.peekable();
                if t_props.peek().is_some() {
                    writer.update_properties(
                        t,
                        layer_id,
                        t_props.map(|(id, prop)| (id, prop.into())),
                    );
                }

                let mut c_props = c_props.peekable();

                if c_props.peek().is_some() {
                    writer.update_metadata(layer_id, c_props.map(|(id, prop)| (id, prop.into())));
                }
            });

        #[cfg(feature = "progress")]
        let _ = pb.update(df.len());
    }

    Ok(())
}

pub(crate) fn extract_secondary_index_col<G: InternalAdditionOps + AdditionOps>(
    secondary_index_index: Option<usize>,
    session: &TemporalGraph,
    df: &DFChunk,
) -> Result<SecondaryIndexCol, GraphError> {
    let secondary_index_col = match secondary_index_index {
        Some(col_index) => {
            // Move the event_id one above the ingested secondary indices.
            let col = df.secondary_index_col(col_index)?;
            session.set_max_event_id(col.max().saturating_add(1));
            col
        }
        None => {
            let start_id = session.reserve_event_ids(df.len());
            SecondaryIndexCol::new_from_range(start_id, start_id + df.len())
        }
    };
    Ok(secondary_index_col)
}

fn resolve_nodes_with_cache<'a>(
    graph: &TemporalGraph,
    cols_to_resolve: &[&'a NodeCol],
    resolved_cols: &[&mut [AtomicUsize]],
) -> Result<
    (
        FxDashMap<GidRef<'a>, VID>,
        Vec<ArcRwLockWriteGuard<MemNodeSegment>>,
    ),
    GraphError,
> {
    let update_fn = |vid: &VID, idx, col_idx| {
        // these types are needed apparently
        let atomics: &&mut [AtomicUsize] = &resolved_cols[col_idx];
        let atomic: &AtomicUsize = &atomics[idx];
        atomic.store(vid.0, Ordering::Relaxed);
    };
    let gid_str_cache = FxDashMap::default();
    let hasher_factory = gid_str_cache.hasher().clone();

    let new_seg_guards = gid_str_cache
        .shards()
        .par_iter()
        .enumerate()
        .map(|(shard_idx, shard)| {
            let mut shard_guard = shard.write();

            // Create hasher function for this shard
            let hash_key = |key: &GidRef<'_>| -> u64 { hasher_factory.hash_one(key) };

            let hasher_fn =
                |tuple: &(GidRef<'_>, SharedValue<_>)| -> u64 { hasher_factory.hash_one(tuple.0) };

            let mut segment_guards = vec![];

            for (col_id, node_col) in cols_to_resolve.iter().enumerate() {
                // Process src_col sequentially for this shard
                for (row, gid) in node_col.iter().enumerate() {
                    // Check if this key belongs to this shard
                    if gid_str_cache.determine_map(&gid) != shard_idx {
                        continue; // Skip, not our shard
                    }

                    let hash = hash_key(&gid);

                    // Check if exists in this shard
                    if let Some((_, value)) = shard_guard.get(hash, |(g, _)| g == &gid) {
                        let v = value.get();
                        update_fn(v, row, col_id);
                    } else {
                        let (v, guards) =
                            unsafe { graph.bulk_load_resolve_node(gid).map_err(into_graph_err)? };
                        segment_guards.extend(guards);
                        let v = v.inner();

                        update_fn(&v, row, col_id);
                        let data = (gid, SharedValue::new(v));
                        shard_guard.insert(hash, data, hasher_fn);
                    }
                }
            }

            Ok::<_, GraphError>(segment_guards)
        })
        .collect::<Result<Vec<Vec<_>>, GraphError>>()?;

    let new_seg_guards = new_seg_guards
        .into_iter()
        .reduce(|mut a, b| {
            a.extend(b);
            a
        })
        .unwrap_or_default();

    Ok((gid_str_cache, new_seg_guards))
}

pub(crate) fn group_rows_by_vid_segment(
    vids: &[VID],
    max_segment_len: u32,
    num_segments: usize,
) -> Vec<Vec<usize>> {
    let mut rows_by_segment = vec![Vec::new(); num_segments];

    for (row, vid) in vids.iter().enumerate() {
        let (segment_id, _) = resolve_pos(vid.index(), max_segment_len);
        let rows = rows_by_segment
            .get_mut(segment_id)
            .expect("segment not found while grouping by vid");

        rows.push(row);
    }

    rows_by_segment
}

#[inline(always)]
fn secondary_index_at(col: &SecondaryIndexCol, row: usize) -> usize {
    match col {
        SecondaryIndexCol::DataFrame(arr) => arr.value(row) as usize,
        SecondaryIndexCol::Range(range) => range.start + row,
    }
}
