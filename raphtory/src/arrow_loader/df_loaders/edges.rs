#[cfg(feature = "progress")]
use crate::arrow_loader::df_loaders::build_progress_bar;
#[cfg(feature = "progress")]
use kdam::BarExt;

use crate::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::{
            cache::NodeResolveCache, extract_secondary_index_col, group_rows_by_vid_segment,
            process_shared_properties, resolve_nodes_with_cache, secondary_index_at,
        },
        layer_col::lift_layer_col,
        node_col::NodeCol,
        prop_handler::*,
        LOAD_POOL,
    },
    db::api::{storage::storage::PersistenceStrategy, view::StaticGraphViewOps},
    errors::{into_graph_err, GraphError, LoadError},
    prelude::*,
};
use arrow::{array::AsArray, datatypes::UInt64Type};
use bytemuck::checked::cast_slice_mut;
use db4_graph::{TemporalGraph, WriteLockedGraph};
use itertools::{izip, Itertools};
use raphtory_api::{
    atomic_extra::{atomic_usize_from_mut_slice, atomic_vid_from_mut_slice},
    core::{
        entities::{edges::edge_ref::Dir, properties::prop::AsPropRef, LayerId, EID},
        storage::{dict_mapper::MaybeNew, timeindex::EventTime},
    },
    ArcRwLockWriteGuard,
};
use raphtory_core::entities::{GidRef, VID};
use raphtory_storage::mutation::addition_ops::{GraphMutationOps, InternalAdditionOps};
use rayon::prelude::*;
use std::{
    cell::LazyCell,
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
};
use storage::{
    api::{edges::EdgeSegmentOps, nodes::NodeSegmentOps},
    pages::{
        locked::{
            edges::{LockedEdgeSegment, WriteLockedEdgeSegments},
            nodes::WriteLockedNodeSegment,
        },
        resolve_pos,
    },
    segments::node::segment::MemNodeSegment,
    Extension,
};
use tracing::error;

#[derive(Debug, Copy, Clone)]
pub struct ColumnNames<'a> {
    pub time: &'a str,
    pub secondary_index: Option<&'a str>,
    pub src: &'a str,
    pub dst: &'a str,
    pub edge_id: Option<&'a str>,
    pub layer_col: Option<&'a str>,
    pub layer_id_col: Option<&'a str>,
}

impl<'a> ColumnNames<'a> {
    pub fn new(
        time: &'a str,
        secondary_index: Option<&'a str>,

        src: &'a str,
        dst: &'a str,

        layer_col: Option<&'a str>,
    ) -> Self {
        Self {
            time,
            secondary_index,
            src,
            dst,
            layer_col,
            edge_id: None,
            layer_id_col: None,
        }
    }

    pub fn with_layer_id_col(mut self, layer_id_col: &'a str) -> Self {
        self.layer_id_col = Some(layer_id_col);
        self
    }

    pub fn with_edge_id_col(mut self, edge_id: &'a str) -> Self {
        self.edge_id = Some(edge_id);
        self
    }
}

#[allow(clippy::too_many_arguments)]
pub fn load_edges_from_df_prefetch<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps,
    I1: Iterator<Item = Result<DFChunk, GraphError>> + Send,
>(
    df_view: DFView<I1>,
    column_names: ColumnNames,
    resolve_nodes: bool, // this is reserved for internal parquet encoders, this cannot be exposed to users
    properties: &[&str],
    metadata: &[&str],
    shared_metadata: Option<&HashMap<String, Prop>>,
    layer: Option<&str>,
    graph: &G,
    delete: bool, // whether to update edge deletions or additions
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
            *result = load_edges_from_df(
                df_view_prefetch,
                column_names,
                resolve_nodes,
                properties,
                metadata,
                shared_metadata,
                layer,
                graph,
                delete,
            );
        });

        for chunk in chunks {
            let is_err = chunk.is_err();
            if let Err(e) = sender.send(chunk) {
                error!("Error sending chunk to loader: {}", e);
                break;
            }
            if is_err {
                break;
            }
        }
    });
    result
}

#[allow(clippy::too_many_arguments)]
pub fn load_edges_from_df<G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps>(
    df_view: DFView<impl IntoIterator<Item = Result<DFChunk, GraphError>>>,
    column_names: ColumnNames,
    resolve_nodes: bool, // this is reserved for internal parquet encoders, this cannot be exposed to users
    properties: &[&str],
    metadata: &[&str],
    shared_metadata: Option<&HashMap<String, Prop>>,
    layer: Option<&str>,
    graph: &G,
    delete: bool, // whether to update edge deletions or additions
) -> Result<(), GraphError> {
    if df_view.is_empty() {
        return Ok(());
    }

    let graph = graph.mutable()?;
    let ColumnNames {
        time,
        secondary_index,
        src,
        dst,
        edge_id,
        layer_col,
        layer_id_col,
    } = column_names;

    let properties_indices = properties
        .iter()
        .map(|name| df_view.get_index(name))
        .collect::<Result<Vec<_>, GraphError>>()?;
    let metadata_indices = metadata
        .iter()
        .map(|name| df_view.get_index(name))
        .collect::<Result<Vec<_>, GraphError>>()?;

    let src_index = df_view.get_index(src)?;
    let dst_index = df_view.get_index(dst)?;
    let time_index = df_view.get_index(time)?;
    let edge_index = edge_id.and_then(|name| df_view.get_index_opt(name));
    let layer_id_index = layer_id_col.and_then(|name| df_view.get_index_opt(name));
    let secondary_index_index = secondary_index
        .map(|col| df_view.get_index(col))
        .transpose()?;
    let layer_index = layer_col.map(|name| df_view.get_index(name)).transpose()?;

    let shared_metadata = process_shared_properties(shared_metadata, |key, dtype| {
        graph
            .resolve_edge_property(key, dtype, true)
            .map_err(into_graph_err)
    })?;
    // resolved outside the chunk's columns, so marked separately below
    let shared_metadata_ids: Vec<usize> = shared_metadata.iter().map(|(id, _)| *id).collect();

    assert!(
        resolve_nodes ^ edge_index.is_some(),
        "resolve_nodes must be false when edge_id is provided or true when edge_id is None, {{resolve_nodes:{resolve_nodes:?}, edge_id:{edge_index:?}}}"
    );

    assert!(
        resolve_nodes ^ layer_id_index.is_some(),
        "resolve_nodes must be false when layer_id is provided or true when layer_id is None, {{resolve_nodes:{resolve_nodes:?}, layer_id:{layer_id_index:?}}}"
    );

    #[cfg(feature = "progress")]
    let mut pb = build_progress_bar("Loading edges".to_string(), df_view.num_rows)?;

    let mut src_col_resolved: Vec<VID> = vec![];
    let mut dst_col_resolved: Vec<VID> = vec![];
    let mut eid_col_resolved: Vec<EID> = vec![];
    let mut eids_exist: Vec<AtomicBool> = vec![]; // exists or needs to be created
    let mut layer_eids_exist: Vec<AtomicBool> = vec![]; // exists or needs to be created
    let mut node_resolve_cache: Option<NodeResolveCache<VID>> = None;

    // held for the whole load
    let mut write_locked_graph = graph.write_lock()?;
    let mut prop_presence = graph
        .edge_meta()
        .temporal_prop_mapper()
        .write_locked_layer_presence();
    let mut meta_presence = graph
        .edge_meta()
        .metadata_mapper()
        .write_locked_layer_presence();

    for chunk in df_view.chunks {
        let df = chunk?;
        let prop_cols =
            combine_properties_arrow(properties, &properties_indices, &df, |key, dtype| {
                graph
                    .resolve_edge_property(key, dtype, false)
                    .map_err(into_graph_err)
            })?;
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
        let (layer_col_resolved, distinct) = layer.resolve_layer(layer_id_values, graph, false)?;

        // mark this chunk's per-layer property presence once
        mark_chunk_prop_presence(
            &mut prop_presence,
            &mut meta_presence,
            Some(&layer_col_resolved),
            &distinct,
            &prop_cols,
            &metadata_cols,
            &shared_metadata_ids,
        );

        let (src_vids, dst_vids, gid_str_cache, new_segment_guards) = if resolve_nodes {
            let cache = node_resolve_cache
                .get_or_insert_with(|| NodeResolveCache::new(df.len(), src_col.dtype()));
            resolve_node_vids_with_cache(
                graph,
                cache,
                &mut src_col_resolved,
                &mut dst_col_resolved,
                &src_col,
                &dst_col,
                df.len(),
            )?
        } else {
            get_or_resolve_node_vids(
                graph,
                src_index,
                dst_index,
                &mut src_col_resolved,
                &mut dst_col_resolved,
                resolve_nodes,
                &df,
                &src_col,
                &dst_col,
            )?
        };

        let time_col = df.time_col(time_index)?;

        // Load the secondary index column if it exists, otherwise generate from start_id.
        let secondary_index_col =
            extract_secondary_index_col::<G>(secondary_index_index, graph, &df)?;

        // node resolution may have created new node segments
        write_locked_graph.extend_nodes(new_segment_guards);
        let max_node_segment_len = write_locked_graph
            .graph()
            .storage()
            .nodes()
            .max_segment_len() as usize;
        let src_rows_by_segment = group_rows_by_vid_segment(
            src_vids,
            max_node_segment_len as u32,
            write_locked_graph.nodes.len(),
        );
        let dst_rows_by_segment = group_rows_by_vid_segment(
            dst_vids,
            max_node_segment_len as u32,
            write_locked_graph.nodes.len(),
        );

        eid_col_resolved.resize_with(df.len(), Default::default);
        eids_exist.resize_with(df.len(), Default::default);
        layer_eids_exist.resize_with(df.len(), Default::default);
        let eid_col_shared = atomic_usize_from_mut_slice(cast_slice_mut(&mut eid_col_resolved));

        let arc_edges = write_locked_graph.graph().storage().edges().clone();

        let max_edge_page_len = arc_edges.max_page_len();

        let eids = edge_index.and_then(|edge_id_col| {
            let eids = df.chunk[edge_id_col]
                .as_primitive_opt::<UInt64Type>()?
                .values()
                .as_ref();
            if let Some(max) = eids.par_iter().max() {
                // allocate required segments up front
                write_locked_graph.resize_segments_to_eid(EID(*max as usize));
            }

            Some(eids)
        });

        let WriteLockedGraph {
            nodes, ref edges, ..
        } = &mut write_locked_graph;

        // Generate all edge_ids + add outbound edges
        let new_edge_segments: Vec<_> = nodes
            .par_iter_mut()
            .enumerate()
            .map(|(segment_id, locked_page)| {
                let src_rows = &src_rows_by_segment[segment_id];
                let dst_rows = &dst_rows_by_segment[segment_id];
                if src_rows.is_empty() && (!resolve_nodes || dst_rows.is_empty()) {
                    // we still need the writer in case we need to flush
                    if locked_page.segment().is_dirty() {
                        let _writer = locked_page.writer();
                    }
                    return vec![];
                }

                // resolve_nodes=false
                // assumes we are loading our own graph, via the parquet loaders,
                // so previous calls have already stored the node ids and types
                if resolve_nodes {
                    store_node_ids(&gid_str_cache, locked_page);
                }

                if src_rows.is_empty() {
                    return vec![];
                }

                let zip = izip!(
                    src_rows.iter().copied(),
                    src_rows.iter().map(|&row| src_vids[row]),
                    src_rows.iter().map(|&row| dst_vids[row]),
                    src_rows.iter().map(|&row| time_col[row]),
                    src_rows
                        .iter()
                        .map(|&row| secondary_index_at(&secondary_index_col, row)),
                    src_rows.iter().map(|&row| layer_col_resolved[row])
                );

                if resolve_nodes {
                    let mut new_edge_segments = vec![];
                    let next_edge_id = |_| {
                        let (page, pos, guard) = arc_edges.reserve_free_pos();
                        if let Some(guard) = guard {
                            new_edge_segments.push(guard);
                        }
                        pos.as_eid(page, arc_edges.max_page_len())
                    };
                    add_and_resolve_outbound_edges(
                        &eids_exist,
                        &layer_eids_exist,
                        &eid_col_shared,
                        zip,
                        next_edge_id,
                        edges,
                        locked_page,
                        delete,
                    );
                    new_edge_segments
                } else {
                    let edge_ids =
                        eids.expect("edge ids column required if resolving nodes is skipped");
                    add_and_resolve_outbound_edges(
                        &eids_exist,
                        &layer_eids_exist,
                        &eid_col_shared,
                        zip,
                        |row| {
                            let eid = EID(edge_ids[row] as usize);
                            arc_edges.increment_edge_segment_count(eid);
                            eid
                        },
                        edges,
                        locked_page,
                        delete,
                    );
                    vec![]
                }
            })
            .flatten()
            .collect();

        // the outbound pass may have created new edge segments
        write_locked_graph.extend_edges(new_edge_segments);
        let edge_rows_by_segment = group_rows_by_eid_segment(
            &eid_col_resolved,
            max_edge_page_len,
            write_locked_graph.edges.len(),
        );

        // inbound edges (node segments) and edge properties (edge segments) only depend on the
        // outbound pass, so they run together: idle cores of one pass's slowest segment pick up
        // work from the other
        let WriteLockedGraph { nodes, edges, .. } = &mut write_locked_graph;
        let inbound_pass = || {
            nodes
                .par_iter_mut()
                .enumerate()
                .for_each(|(segment_id, shard)| {
                    let rows = &dst_rows_by_segment[segment_id];
                    if rows.is_empty() {
                        // we still need the writer in case we need to flush
                        if shard.segment().is_dirty() {
                            let _writer = shard.writer();
                        }
                        return;
                    }

                    let zip = izip!(
                        rows.iter().copied(),
                        rows.iter().map(|&row| src_vids[row]),
                        rows.iter().map(|&row| dst_vids[row]),
                        rows.iter().map(|&row| eid_col_resolved[row]),
                        rows.iter().map(|&row| time_col[row]),
                        rows.iter()
                            .map(|&row| secondary_index_at(&secondary_index_col, row)),
                        rows.iter().map(|&row| layer_col_resolved[row]),
                        rows.iter()
                            .map(|&row| layer_eids_exist[row].load(Ordering::Relaxed)),
                        rows.iter()
                            .map(|&row| eids_exist[row].load(Ordering::Relaxed))
                    );
                    update_inbound_edges(shard, zip, delete);
                });
        };
        let edge_props_pass = || {
            edges
                .par_iter_mut()
                .enumerate()
                .for_each(|(segment_id, shard)| {
                    let rows = &edge_rows_by_segment[segment_id];
                    if rows.is_empty() {
                        // we still need the writer in case we need to flush
                        if shard.segment().is_dirty() {
                            let _writer = shard.writer();
                        }
                        return;
                    }

                    let zip = izip!(
                        rows.iter().copied(),
                        rows.iter().map(|&row| src_vids[row]),
                        rows.iter().map(|&row| dst_vids[row]),
                        rows.iter().map(|&row| time_col[row]),
                        rows.iter()
                            .map(|&row| secondary_index_at(&secondary_index_col, row)),
                        rows.iter().map(|&row| eid_col_resolved[row]),
                        rows.iter().map(|&row| layer_col_resolved[row]),
                        rows.iter()
                            .map(|&row| eids_exist[row].load(Ordering::Relaxed))
                    );
                    update_edge_properties(
                        &shared_metadata,
                        &prop_cols,
                        &metadata_cols,
                        shard,
                        zip,
                        delete,
                    );
                });
        };
        rayon::join(inbound_pass, edge_props_pass);

        #[cfg(feature = "progress")]
        let _ = pb.update(df.len());
    }
    // the bulk writers appended node additions and edge property times unordered; order them
    // once, in parallel
    let WriteLockedGraph { nodes, edges, .. } = &mut write_locked_graph;
    rayon::join(|| nodes.finish_bulk_load(), || edges.finish_bulk_load());
    Ok::<_, GraphError>(())
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn resolve_node_vids_with_cache<'a>(
    graph: &TemporalGraph,
    node_cache: &mut NodeResolveCache<VID>,
    src_col_resolved: &'a mut Vec<VID>,
    dst_col_resolved: &'a mut Vec<VID>,
    src_col: &'a NodeCol,
    dst_col: &'a NodeCol,
    len: usize,
) -> Result<
    (
        &'a [VID],
        &'a [VID],
        Vec<(GidRef<'a>, VID)>,
        Vec<ArcRwLockWriteGuard<MemNodeSegment>>,
    ),
    GraphError,
> {
    src_col_resolved.resize_with(len, Default::default);
    dst_col_resolved.resize_with(len, Default::default);

    let atomic_src_col = atomic_vid_from_mut_slice(src_col_resolved);
    let atomic_dst_col = atomic_vid_from_mut_slice(dst_col_resolved);

    let resolve_gid = |gid: GidRef<'_>| unsafe {
        graph
            .bulk_load_resolve_node(gid)
            .map(|(vid, new_seg_guards)| (vid.inner(), new_seg_guards))
            .map_err(into_graph_err)
    };

    let new_segment_guards = node_cache
        .par_iter_mut()
        .map(|mut shard| {
            let mut new_segment_guards = vec![];

            let iter = izip!(
                src_col.iter(),
                dst_col.iter(),
                atomic_src_col.iter(),
                atomic_dst_col.iter()
            );

            for (src, dst, src_vid, dst_vid) in iter {
                if shard.is_in_shard(src) {
                    let vid = shard
                        .resolve_with(src, || match resolve_gid(src) {
                            Ok((vid, guards)) => {
                                new_segment_guards.extend(guards);
                                Ok(vid)
                            }
                            Err(e) => Err(e),
                        })?
                        .inner();
                    src_vid.store(vid.0, Ordering::Relaxed);
                }

                if shard.is_in_shard(dst) {
                    let vid = shard
                        .resolve_with(dst, || match resolve_gid(dst) {
                            Ok((vid, guards)) => {
                                new_segment_guards.extend(guards);
                                Ok(vid)
                            }
                            Err(e) => Err(e),
                        })?
                        .inner();
                    dst_vid.store(vid.0, Ordering::Relaxed);
                }
            }
            Ok::<_, GraphError>(new_segment_guards)
        })
        .collect::<Result<Vec<Vec<ArcRwLockWriteGuard<MemNodeSegment>>>, GraphError>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();

    let mut node_ids = src_col
        .iter()
        .chain(dst_col.iter())
        .zip(
            src_col_resolved
                .iter()
                .copied()
                .chain(dst_col_resolved.iter().copied()),
        )
        .collect::<Vec<_>>();

    node_ids.par_sort_unstable();
    node_ids.dedup();

    Ok((
        src_col_resolved.as_slice(),
        dst_col_resolved.as_slice(),
        node_ids,
        new_segment_guards,
    ))
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn get_or_resolve_node_vids<'a: 'c, 'b: 'c, 'c>(
    graph: &TemporalGraph,
    src_index: usize,
    dst_index: usize,
    src_col_resolved: &'a mut Vec<VID>,
    dst_col_resolved: &'a mut Vec<VID>,
    resolve_nodes: bool,
    df: &'b DFChunk,
    src_col: &'a NodeCol,
    dst_col: &'a NodeCol,
) -> Result<
    (
        &'c [VID],
        &'c [VID],
        Vec<(GidRef<'a>, VID)>,
        Vec<ArcRwLockWriteGuard<MemNodeSegment>>,
    ),
    GraphError,
> {
    if resolve_nodes {
        src_col_resolved.resize_with(df.len(), Default::default);
        dst_col_resolved.resize_with(df.len(), Default::default);

        let atomic_src_col = atomic_vid_from_mut_slice(src_col_resolved);
        let atomic_dst_col = atomic_vid_from_mut_slice(dst_col_resolved);

        let (gid_str_cache, new_seg_guards) = resolve_nodes_with_cache(
            graph,
            [src_col, dst_col].as_ref(),
            [atomic_src_col, atomic_dst_col].as_ref(),
        )?;
        Ok((
            src_col_resolved.as_slice(),
            dst_col_resolved.as_slice(),
            gid_str_cache.into_iter().collect(),
            new_seg_guards,
        ))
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
        Ok((
            bytemuck::cast_slice(srcs),
            bytemuck::cast_slice(dsts),
            vec![],
            vec![],
        ))
    }
}

fn update_edge_properties<ES: EdgeSegmentOps<Extension = Extension>>(
    shared_metadata: &[(usize, Prop)],
    prop_cols: &PropCols,
    metadata_cols: &PropCols,
    shard: &mut LockedEdgeSegment<'_, ES>,
    zip: impl Iterator<Item = (usize, VID, VID, i64, usize, EID, usize, bool)>,
    delete: bool,
) {
    let mut t_props = vec![];
    let mut c_props = vec![];

    let segment_resolver = shard.resolver();
    let mut writer = LazyCell::new(|| shard.bulk_writer());

    for (row, src, dst, time, secondary_index, eid, layer, exists) in zip {
        if let Some(eid_pos) = segment_resolver(eid) {
            let t = EventTime(time, secondary_index);

            t_props.clear();
            t_props.extend(prop_cols.iter_row(row));

            c_props.clear();
            c_props.extend(metadata_cols.iter_row(row));
            c_props.extend(
                shared_metadata
                    .iter()
                    .map(|(id, prop)| (*id, prop.as_prop_ref())),
            );

            if !delete {
                writer.bulk_add_edge(
                    t,
                    eid_pos,
                    src,
                    dst,
                    exists,
                    LayerId(layer),
                    c_props.drain(..),
                    t_props.drain(..),
                );
            } else {
                writer.bulk_delete_edge(t, eid_pos, src, dst, exists, LayerId(layer));
            }
        }
    }
}

fn update_inbound_edges<NS: NodeSegmentOps<Extension = Extension>>(
    shard: &mut WriteLockedNodeSegment<'_, NS>,
    zip: impl Iterator<Item = (usize, VID, VID, EID, i64, usize, usize, bool, bool)>,
    delete: bool,
) {
    let resolver = shard.resolver();
    let mut writer = LazyCell::new(|| shard.bulk_writer());
    for (
        _row,
        src,
        dst,
        eid,
        time,
        secondary_index,
        layer,
        edge_exists_in_layer,
        edge_exists_in_static_graph,
    ) in zip
    {
        if let Some(dst_pos) = resolver(dst) {
            let t = EventTime(time, secondary_index);

            if !edge_exists_in_static_graph {
                writer.add_static_inbound_edge(dst_pos, src, eid);
            }
            let elid = if delete {
                eid.into_layer_deletion(LayerId(layer), Dir::Into)
            } else {
                eid.into_layer_addition(LayerId(layer), Dir::Into)
            };

            if src != dst {
                if edge_exists_in_layer {
                    writer.update_timestamp(t, dst_pos, elid);
                } else {
                    writer.add_inbound_edge(Some(t), dst_pos, src, elid);
                }
            } else {
                // self-loop edge, only add once
                if !edge_exists_in_layer {
                    writer.add_inbound_edge(None, dst_pos, src, elid);
                }
            }
        }
    }
}

#[allow(clippy::type_complexity, clippy::too_many_arguments)]
fn add_and_resolve_outbound_edges<
    EXT: PersistenceStrategy<NS = NS, ES = ES>,
    NS: NodeSegmentOps<Extension = EXT>,
    ES: EdgeSegmentOps<Extension = EXT>,
>(
    eids_exist: &[AtomicBool],
    layer_eids_exist: &[AtomicBool],
    eid_col_shared: &&mut [AtomicUsize],
    zip: impl Iterator<Item = (usize, VID, VID, i64, usize, usize)>,
    mut next_edge_id: impl FnMut(usize) -> EID,
    edges: &WriteLockedEdgeSegments<'_, ES>,
    locked_page: &mut WriteLockedNodeSegment<'_, NS>,
    delete: bool,
) {
    let resolver = locked_page.resolver();
    let mut writer = LazyCell::new(|| locked_page.bulk_writer());
    for (row, src, dst, time, secondary_index, layer) in zip {
        if let Some(src_pos) = resolver(src) {
            let t = EventTime(time, secondary_index);

            // find the original EID in the static graph if it exists
            // otherwise create a new one
            let edge_id = if let Some(edge_id) = writer.get_out_edge(src_pos, dst, LayerId(0)) {
                eid_col_shared[row].store(edge_id.0, Ordering::Relaxed);
                eids_exist[row].store(true, Ordering::Relaxed);
                MaybeNew::Existing(edge_id)
            } else {
                let edge_id = next_edge_id(row);
                writer.add_static_outbound_edge(src_pos, dst, edge_id);
                eid_col_shared[row].store(edge_id.0, Ordering::Relaxed);
                eids_exist[row].store(false, Ordering::Relaxed);
                MaybeNew::New(edge_id)
            };

            let edge_id = edge_id.map(|eid| {
                if delete {
                    eid.into_layer_deletion(LayerId(layer), Dir::Out)
                } else {
                    eid.into_layer_addition(LayerId(layer), Dir::Out)
                }
            });

            let exists = !edge_id.is_new()
                && (edges.exists(edge_id.inner())
                    || writer
                        .get_out_edge(src_pos, dst, edge_id.inner().layer())
                        .is_some());

            layer_eids_exist[row].store(exists, Ordering::Relaxed);

            if exists {
                writer.update_timestamp(t, src_pos, edge_id.inner());
            } else {
                writer.add_outbound_edge(Some(t), src_pos, dst, edge_id.inner());
            }
        }
    }
}

fn group_rows_by_eid_segment(
    eids: &[EID],
    max_segment_len: u32,
    num_segments: usize,
) -> Vec<Vec<usize>> {
    let mut rows_by_segment = vec![Vec::new(); num_segments];
    for (row, eid) in eids.iter().enumerate() {
        let (segment_id, _) = resolve_pos(*eid, max_segment_len);
        let rows = rows_by_segment
            .get_mut(segment_id)
            .expect("segment not found while grouping by eid");
        rows.push(row);
    }
    rows_by_segment
}

pub fn store_node_ids<NS: NodeSegmentOps<Extension = Extension>>(
    gid_str_cache: &[(GidRef<'_>, VID)],
    locked_page: &mut WriteLockedNodeSegment<'_, NS>,
) {
    let resolver = locked_page.resolver();
    let mut writer = LazyCell::new(|| locked_page.bulk_writer());
    for (src_gid, vid) in gid_str_cache.iter() {
        if let Some(src_pos) = resolver(*vid) {
            writer.store_node_id(src_pos, (*src_gid).into());
        }
    }
}
