use crate::{
    core::utils::iter::GenLockedIter,
    db::{
        api::{
            state::{
                ops::{FilterOps, GraphView},
                Index,
            },
            view::internal::List,
        },
        graph::node::NodeView,
    },
    errors::GraphError,
    parquet_encoder::{
        derive_schema,
        model::{ParquetCNode, ParquetTNode},
        run_encode_indexed, RecordBatchSink, LAYER_COL, LAYER_ID_COL, NODE_GID_COL, NODE_VID_COL,
        ROW_GROUP_SIZE, SECONDARY_INDEX_COL, TIME_COL, TYPE_COL, TYPE_ID_COL,
    },
    prelude::NodeViewOps,
};
use arrow::datatypes::{DataType, Field, SchemaRef};
use either::Either;
use itertools::Itertools;
use raphtory_api::{
    core::entities::properties::meta::{DEFAULT_NODE_TYPE_ID, STATIC_GRAPH_LAYER_ID},
    iter::IntoDynBoxed,
};
use raphtory_core::entities::VID;
use raphtory_storage::graph::{graph::GraphStorage, nodes::nodes_ref::NodesStorageEntry};
use rayon::prelude::*;
use std::ops::Deref;

pub(crate) fn get_nodes_par_iter<'a, G: GraphView>(
    g: &'a G,
    node_list: &'a List<VID>,
    list_trusted: bool,
    nodes_locked: &'a NodesStorageEntry,
) -> impl ParallelIterator<Item = (usize, impl Iterator<Item = NodeView<'a, &'a G>> + 'a)> {
    let filtered = g.filtered();

    match node_list {
        // TODO: use the node type index instead of scanning every row group
        List::All
        | List::NodeTypeIdx { .. }
        | List::List {
            elems: Index::Full(_),
        } => Either::Left(
            nodes_locked
                .row_groups_par_iter()
                .map(move |(chunk, vids)| {
                    (
                        chunk,
                        Either::Left(vids.filter_map(move |vid| {
                            let node = g.core_node(vid);
                            if !filtered || g.filter_node(node.as_ref()) {
                                Some(NodeView::new_internal(g, vid))
                            } else {
                                None
                            }
                        })),
                    )
                }),
        ),
        List::List { elems } => {
            let chunk_size = (elems.len() / rayon::current_num_threads().max(1)).max(1);
            let keys = match elems {
                Index::Partial(index) => Either::Left(Either::Left(index.par_iter().copied())),
                Index::Sorted { keys, .. } => Either::Left(Either::Right(keys.par_iter().copied())),
                Index::Roaring { .. } => Either::Right(elems.clone().into_par_iter()),
                Index::Full(_) => unreachable!("matched by the first arm"),
            };
            let iter = keys
                .chunks(chunk_size)
                .enumerate()
                .map(move |(c_id, chunk)| {
                    (
                        c_id,
                        Either::Right(chunk.into_iter().filter_map(move |vid| {
                            let node = g.core_node(vid);
                            if list_trusted || g.filter_node(node.as_ref()) {
                                Some(NodeView::new_internal(g, vid))
                            } else {
                                None
                            }
                        })),
                    )
                });
            Either::Right(iter)
        }
    }
}

/// The columns every node update row starts with; one column per temporal property follows.
pub(crate) fn node_tprop_fixed_fields(id_type: &DataType) -> Vec<Field> {
    vec![
        Field::new(NODE_GID_COL, id_type.clone(), false),
        Field::new(NODE_VID_COL, DataType::UInt64, false),
        Field::new(TYPE_COL, DataType::Utf8, true),
        Field::new(TIME_COL, DataType::Int64, false),
        Field::new(SECONDARY_INDEX_COL, DataType::UInt64, true),
        Field::new(LAYER_COL, DataType::Utf8, true),
        Field::new(LAYER_ID_COL, DataType::UInt64, false),
    ]
}

/// The schema of the batches [`encode_node_rows`] produces for `g`; a hidden prop in view `g` gets
/// no column.
pub(crate) fn node_tprop_schema<G: GraphView>(g: &G) -> Result<SchemaRef, GraphError> {
    derive_schema(
        &g.node_meta()
            .temporal_prop_mapper()
            .deep_clone_ids(g.node_visible_temporal_prop_ids()),
        g.id_type(),
        node_tprop_fixed_fields,
    )
}

/// `graph_locked` is the caller's lock of `g`'s storage, so that every table sees the same state.
pub(crate) fn encode_nodes_tprop<G: GraphView, S: RecordBatchSink>(
    g: &G,
    graph_locked: &GraphStorage,
    sink_factory_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
) -> Result<(), GraphError> {
    let nodes_locked = graph_locked.nodes();
    let (node_list, list_trusted) = g.trusted_node_list();
    encode_node_rows(
        g,
        node_tprop_schema(g)?,
        get_nodes_par_iter(g, &node_list, list_trusted, &nodes_locked),
        false,
        sink_factory_fn,
    )
}

/// Encodes one row per update of the given nodes, as seen through `g`, into batches of `schema`,
/// which should have the columns of [`node_tprop_schema`]. With `latest_only`, only the updates that hold
/// the latest value of a property are encoded, each with just those properties.
pub(crate) fn encode_node_rows<'a, G, I, S>(
    g: &'a G,
    schema: SchemaRef,
    nodes: impl ParallelIterator<Item = (usize, I)>,
    latest_only: bool,
    sink_factory_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
) -> Result<(), GraphError>
where
    G: GraphView,
    I: Iterator<Item = NodeView<'a, &'a G>>,
    S: RecordBatchSink,
{
    // get read locks on the mappers once
    let cols = g.node_meta().temporal_prop_mapper().all_keys();
    let node_types = g.node_meta().node_type_meta().all_keys();
    let layers = g.node_meta().layer_meta().all_keys();
    let prop_ids = g.node_visible_temporal_prop_ids().collect_vec();
    let (cols, node_types, layers, prop_ids) = (
        cols.deref(),
        node_types.deref(),
        layers.deref(),
        prop_ids.deref(),
    );
    run_encode_indexed(
        g,
        schema,
        nodes,
        sink_factory_fn,
        |nodes, _g, decoder, sink| {
            for node_rows in nodes
                .flat_map(move |node| {
                    GenLockedIter::from(node, |node| {
                        let rows = if latest_only {
                            node.latest_rows(prop_ids).into_dyn_boxed()
                        } else {
                            node.rows()
                        };
                        // the same for every row of the node
                        let export_id = node.id();
                        let type_id = node.node_type_id();
                        let export_node_type =
                            (type_id != DEFAULT_NODE_TYPE_ID).then(|| &node_types[type_id]);
                        rows.map(move |(t, layer_id, props)| ParquetTNode {
                            export_id: export_id.clone(),
                            export_vid: node.node.0,
                            export_node_type,
                            // null for STATIC_GRAPH_LAYER
                            export_layer: (layer_id != STATIC_GRAPH_LAYER_ID)
                                .then(|| &layers[layer_id.0]),
                            export_layer_id: layer_id.0,
                            cols,
                            t,
                            props,
                        })
                        .into_dyn_boxed()
                    })
                })
                .chunks(ROW_GROUP_SIZE)
                .into_iter()
                .map(|chunk| chunk.collect_vec())
            {
                decoder.serialize(&node_rows)?;
                if let Some(rb) = decoder.flush()? {
                    RecordBatchSink::send_batch(sink, rb)?;
                }
            }
            Ok(())
        },
    )
}

/// The columns every node metadata row starts with; one column per metadata key follows.
pub(crate) fn node_cprop_fixed_fields(id_type: &DataType) -> Vec<Field> {
    vec![
        Field::new(NODE_GID_COL, id_type.clone(), false),
        Field::new(NODE_VID_COL, DataType::UInt64, false),
        Field::new(TYPE_COL, DataType::Utf8, true),
        Field::new(TYPE_ID_COL, DataType::UInt64, true),
    ]
}

/// The schema of the batches [`encode_node_metadata`] produces for `g`; a hidden prop in view `g` gets
/// no column.
pub(crate) fn node_cprop_schema<G: GraphView>(g: &G) -> Result<SchemaRef, GraphError> {
    derive_schema(
        &g.node_meta()
            .metadata_mapper()
            .deep_clone_ids(g.node_visible_metadata_ids()),
        g.id_type(),
        node_cprop_fixed_fields,
    )
}

/// `graph_locked` is the caller's lock of `g`'s storage, so that every table sees the same state.
pub(crate) fn encode_nodes_cprop<G: GraphView, S: RecordBatchSink>(
    g: &G,
    graph_locked: &GraphStorage,
    sink_factory_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
) -> Result<(), GraphError> {
    let nodes_locked = graph_locked.nodes();
    let (node_list, list_trusted) = g.trusted_node_list();
    encode_node_metadata(
        g,
        node_cprop_schema(g)?,
        get_nodes_par_iter(g, &node_list, list_trusted, &nodes_locked),
        sink_factory_fn,
    )
}

/// Encodes one metadata row for each of the given nodes, as seen through `g`, into batches of
/// `schema`, which should have the columns of [`node_cprop_schema`].
pub(crate) fn encode_node_metadata<'a, G, I, S>(
    g: &'a G,
    schema: SchemaRef,
    nodes: impl ParallelIterator<Item = (usize, I)>,
    sink_factory_fn: impl Fn(SchemaRef, usize, usize) -> Result<S, GraphError> + Sync,
) -> Result<(), GraphError>
where
    G: GraphView,
    I: Iterator<Item = NodeView<'a, &'a G>>,
    S: RecordBatchSink,
{
    // get read locks on the mappers once
    let cols = g.node_meta().metadata_mapper().all_keys();
    let node_types = g.node_meta().node_type_meta().all_keys();
    let metadata_ids = g.node_visible_metadata_ids().collect_vec();
    let (cols, node_types, metadata_ids) = (cols.deref(), node_types.deref(), metadata_ids.deref());
    run_encode_indexed(
        g,
        schema,
        nodes,
        sink_factory_fn,
        |nodes, _g, decoder, sink| {
            for node_rows in nodes
                .map(move |node| {
                    let type_id = node.node_type_id();
                    ParquetCNode {
                        node,
                        export_vid: node.node.0,
                        export_node_type: (type_id != DEFAULT_NODE_TYPE_ID)
                            .then(|| &node_types[type_id]),
                        export_node_type_id: type_id,
                        cols,
                        metadata_ids,
                    }
                })
                .chunks(ROW_GROUP_SIZE)
                .into_iter()
                .map(|chunk| chunk.collect_vec())
            // scope for the decoder
            {
                decoder.serialize(&node_rows)?;

                if let Some(rb) = decoder.flush()? {
                    RecordBatchSink::send_batch(sink, rb)?;
                }
            }

            Ok(())
        },
    )
}
