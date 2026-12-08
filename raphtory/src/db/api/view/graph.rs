#[cfg(feature = "io")]
use crate::serialise::metadata::build_graph_metadata;
use crate::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::{
            edge_props::load_edges_metadata_from_df as load_edge_props_from_df,
            edges::{load_edges_from_df, ColumnNames},
            load_edge_deletions_from_df, load_graph_props_from_df,
            nodes::{load_node_props_from_df, load_nodes_from_df},
        },
        LOAD_POOL,
    },
    core::entities::{nodes::node_ref::AsNodeRef, LayerIds, VID},
    db::{
        api::{
            properties::{Metadata, Properties},
            state::ops::filter::NodeTypeFilterOp,
            view::{internal::*, time_bounds, *},
        },
        graph::{
            edge::EdgeView,
            edges::Edges,
            node::NodeView,
            nodes::Nodes,
            views::{
                cached_view::CachedView, filter::node_filtered_graph::NodeFilteredGraph,
                node_subgraph::NodeSubgraph, property_redacted_graph::PropertyRedaction,
                valid_graph::ValidGraph, PropertyRedactedGraph,
            },
        },
    },
    errors::GraphError,
    parquet_encoder::{
        encode_edge_cprop, encode_edge_deletions, encode_edge_tprop, encode_graph_cprop,
        encode_graph_tprop, encode_nodes_cprop, encode_nodes_tprop, RecordBatchSink, DST_GID_COL,
        DST_VID_COL, EDGE_COL_ID, ENCODE_POOL, LAYER_COL, LAYER_ID_COL, NODE_GID_COL, NODE_VID_COL,
        SECONDARY_INDEX_COL, SRC_GID_COL, SRC_VID_COL, TIME_COL, TYPE_COL, TYPE_ID_COL,
    },
    prelude::*,
};
use arrow::array::RecordBatch;
use db4_graph::TemporalGraph;
use either::Either;
#[cfg(feature = "io")]
use raphtory_api::core::storage::graph_folder::GraphPaths;
#[cfg(feature = "io")]
use raphtory_api::core::storage::graph_folder::Metadata as GraphFolderMetadata;
use raphtory_api::core::{
    entities::{edges::edge_ref::Dir, properties::meta::Meta},
    storage::{arc_str::ArcStr, timeindex::EventTime},
    Direction,
};
use raphtory_core::utils::iter::GenLockedIter;
use raphtory_storage::graph::{
    edges::edge_storage_ops::EdgeStorageOps, graph::GraphStorage,
    nodes::node_storage_ops::NodeStorageOps,
};
use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::{any::Any, path::Path, sync::Arc};
use storage::{
    api::node_type_index::NodeTypeIndexOps, persist::strategy::PersistenceStrategy, Config,
    Extension,
};

/// This trait GraphViewOps defines operations for accessing
/// information about a graph. The trait has associated types
/// that are used to define the type of the nodes, edges
/// and the corresponding iterators.
pub trait GraphViewOps<'graph>: GraphView + 'graph {
    /// Return an iterator over all edges in the graph.
    fn edges(&self) -> Edges<'graph, Self>;

    /// Return an unlocked iterator over all edges in the graph.
    fn edges_unlocked(&self) -> Edges<'graph, Self>;

    /// Return a View of the nodes in the Graph
    fn nodes(&self) -> Nodes<'graph, Self>;

    /// Materializes the view into a new graph.
    /// If a path is provided, it will be used to store the new graph
    /// (assuming the storage feature is enabled). Inherits config from the graph.
    #[cfg(feature = "io")]
    fn materialize_at(
        &self,
        path: &(impl GraphPaths + ?Sized),
    ) -> Result<MaterializedGraph, GraphError> {
        self.materialize_at_with_config(path, self.core_graph().extension().config().clone().into())
    }

    /// Materializes the view into a new graph.
    /// If a path is provided, it will be used to store the new graph
    /// (assuming the storage feature is enabled). Sets a new config.
    #[cfg(feature = "io")]
    fn materialize_at_with_config(
        &self,
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<MaterializedGraph, GraphError>;

    fn materialize(&self) -> Result<MaterializedGraph, GraphError>;

    fn subgraph<I: IntoIterator<Item = V>, V: AsNodeRef>(&self, nodes: I) -> NodeSubgraph<Self>;

    fn cache_view(&self) -> CachedView<Self>;

    fn valid(&self) -> ValidGraph<Self>;

    fn subgraph_node_types<I: IntoIterator<Item = V>, V: AsRef<str>>(
        &self,
        nodes_types: I,
    ) -> NodeFilteredGraph<Self, NodeTypeFilterOp>;

    fn exclude_nodes<I: IntoIterator<Item = V>, V: AsNodeRef>(
        &self,
        nodes: I,
    ) -> NodeSubgraph<Self>;

    /// Create a view that hides the property keys specified in `redaction`.
    /// Build the redaction with [`PropertyRedaction`]'s `with_*` methods, e.g.:
    /// ```ignore
    /// graph.exclude_properties(
    ///     PropertyRedaction::default().with_node_props(["salary"]).with_edge_meta(["ref"])
    /// )
    /// ```
    fn exclude_properties(&self, redaction: &PropertyRedaction) -> PropertyRedactedGraph<Self>;

    /// Return all the layer ids in the graph
    fn unique_layers(&self) -> BoxedIter<ArcStr>;

    /// Get the `EventTime` of the earliest activity in the graph.
    fn earliest_time(&self) -> Option<EventTime>;

    /// Get the `EventTime` of the latest activity in the graph.
    fn latest_time(&self) -> Option<EventTime>;

    /// Get the `EventTime` of the earliest edge activity in the graph.
    ///
    /// Unlike [`earliest_time`](Self::earliest_time), this ignores node-only
    /// and graph-property events, so it answers "when did this graph first
    /// have an edge". `None` when the view has no edges.
    fn earliest_edge_time(&self) -> Option<EventTime> {
        self.edges().earliest_time().flatten().min()
    }

    /// Get the `EventTime` of the latest edge activity in the graph.
    ///
    /// The edge-only counterpart of [`latest_time`](Self::latest_time);
    /// `None` when the view has no edges.
    fn latest_edge_time(&self) -> Option<EventTime> {
        self.edges().latest_time().flatten().max()
    }

    /// Return the number of nodes in the graph.
    fn count_nodes(&self) -> usize;

    /// Check if the graph is empty.
    fn is_empty(&self) -> bool {
        self.count_nodes() == 0
    }

    /// Return the number of edges in the graph.
    fn count_edges(&self) -> usize;

    // Return the number of temporal edges in the graph.
    fn count_temporal_edges(&self) -> usize;

    /// Check if the graph contains a node `v`.
    fn has_node<T: AsNodeRef>(&self, v: T) -> bool;

    /// Check if the graph contains an edge given a pair of nodes `(src, dst)`.
    fn has_edge<T: AsNodeRef>(&self, src: T, dst: T) -> bool;

    /// Get a node `v`.
    fn node<T: AsNodeRef>(&self, v: T) -> Option<NodeView<'graph, Self>>;

    /// Get an edge `(src, dst)`.
    fn edge<T: AsNodeRef>(&self, src: T, dst: T) -> Option<EdgeView<Self>>;

    /// Get all property values of this graph.
    ///
    /// Returns:
    ///
    /// A view of the properties of the graph
    fn properties(&self) -> Properties<Self>;

    /// Get a view of the metadat for this graph
    fn metadata(&self) -> Metadata<'graph, Self>;
}

#[inline]
fn edges_inner<'graph, G: GraphView + 'graph>(g: &G, locked: bool) -> Edges<'graph, G> {
    let edges: Arc<
        dyn Fn(DynGraphArc<'graph>) -> BoxedLIter<'graph, EdgeRef> + Send + Sync + 'graph,
    > = Arc::new(move |graph| {
        // a listed domain (a window's edge mask): walk it rather than every listed node's
        // adjacency, which visits each node's whole edge history. A domain, not an answer:
        // every listed edge is still checked, endpoints included (`filter_edge`)
        if let EdgeList::List { elems } = graph.edge_list() {
            let graph = graph.clone();
            let gs = if locked {
                graph.core_graph().lock()
            } else {
                graph.core_graph().clone()
            };
            return GenLockedIter::from((gs, elems, graph), move |(gs, elems, graph)| {
                let edges = gs.edges();
                elems
                    .iter()
                    .filter_map(move |eid| {
                        let edge = edges.edge(eid, Dir::Out);
                        graph.filter_edge(edge.as_ref()).then(|| edge.edge_ref())
                    })
                    .into_dyn_boxed()
            })
            .into_dyn_boxed();
        }
        edges_from_node_list(graph, locked)
    });
    Edges::new(g.clone(), edges)
}

/// The edges of a graph without a listed edge domain: every edge, or the out-edges of its
/// listed nodes.
fn edges_from_node_list<'graph>(
    graph: DynGraphArc<'graph>,
    locked: bool,
) -> BoxedLIter<'graph, EdgeRef> {
    match graph.trusted_node_list() {
        (NodeList::All, _) => {
            let layer_ids = graph.layer_ids().clone();
            let graph = graph.clone();
            let gs = if locked {
                graph.core_graph().lock()
            } else {
                graph.core_graph().clone()
            };

            GenLockedIter::from((gs, layer_ids, graph), move |(gs, layer_ids, graph)| {
                let edges = gs.edges();
                let iter = edges.iter(layer_ids);
                if graph.filtered_excluding_layers() {
                    iter.filter_map(|e| graph.filter_edge(e.as_ref()).then(|| e.edge_ref()))
                        .into_dyn_boxed()
                } else {
                    iter.map(|e| e.edge_ref()).into_dyn_boxed()
                }
            })
            .into_dyn_boxed()
        }
        (node_list, list_trusted) => {
            let graph = graph.clone();
            let gs = if locked {
                graph.core_graph().lock()
            } else {
                graph.core_graph().clone()
            };
            let nodes = node_list.nodes_iter(&gs);
            // The `node_edges` function below trusts the local node (it only filters
            // the remote endpoint of each edge). For an untrusted node list, — e.g. the intersection of an enumerable filter with a non-enumerable one,
            // as produced by `AndFilteredGraph::node_list` — we need to explicitly filter the local node as well.
            if list_trusted {
                nodes
                    .flat_map(move |node| {
                        node_edges(gs.clone(), graph.clone(), node, Direction::OUT)
                    })
                    .into_dyn_boxed()
            } else {
                let graph_copy = graph.clone();
                let gs_copy = gs.clone();
                nodes
                    .filter(move |node| {
                        // layer/window/edge filters are handled below, only explict node filters need to be handled here
                        graph_copy.internal_filter_node(
                            gs_copy.core_node(*node).as_ref(),
                            graph_copy.layer_ids(),
                        )
                    })
                    .flat_map(move |node| {
                        node_edges(gs.clone(), graph.clone(), node, Direction::OUT)
                    })
                    .into_dyn_boxed()
            }
        }
    }
}

fn df_view_from_record_batch(
    batch: RecordBatch,
) -> DFView<impl Iterator<Item = Result<DFChunk, GraphError>> + Send> {
    let (schema, columns, num_rows) = batch.into_parts();
    let field_names = schema
        .fields()
        .iter()
        .map(|field| field.name().to_string())
        .collect();

    DFView::new(
        field_names,
        std::iter::once(Ok(DFChunk::new(columns))),
        Some(num_rows),
    )
}

fn df_columns_except(names: &[String], exclude: &[&str]) -> Vec<String> {
    names
        .iter()
        .map(|name| name.as_str())
        .filter(|name| !exclude.contains(name))
        .map(str::to_string)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RecordBatchKind {
    EdgesT,
    EdgesC,
    EdgesD,
    NodesT,
    NodesC,
    GraphT,
    GraphC,
}

#[derive(Debug, Clone)]
pub(crate) struct RecordBatchMessage {
    batch: RecordBatch,
    kind: RecordBatchKind,
}

impl RecordBatchMessage {
    pub(crate) fn kind(&self) -> RecordBatchKind {
        self.kind
    }

    pub(crate) fn into_batch(self) -> RecordBatch {
        self.batch
    }
}

/// This RecordBatchSink allows for RecordBatches to be sent from multithreaded contexts (such as the parquet serializer)
/// to be consumed by the receiver.
#[derive(Debug, Clone)]
pub(crate) struct ChannelRecordBatchSink {
    tx: crossbeam_channel::Sender<RecordBatchMessage>,
    kind: RecordBatchKind,
}

impl ChannelRecordBatchSink {
    pub(crate) fn new(
        tx: crossbeam_channel::Sender<RecordBatchMessage>,
        kind: RecordBatchKind,
    ) -> Self {
        Self { tx, kind }
    }
}

impl RecordBatchSink for ChannelRecordBatchSink {
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), GraphError> {
        // sinks propagate their record batch kind to their messages
        let record_batch_message = RecordBatchMessage {
            batch,
            kind: self.kind,
        };

        self.tx
            .send(record_batch_message)
            .map_err(|e| GraphError::IOErrorMsg(format!("RecordBatch receiver was dropped: {e}")))
    }

    fn finish(self) -> Result<(), GraphError> {
        // implicitly drops self, so the transmitter (tx) is dropped as well
        Ok(())
    }
}

pub fn materialize_impl(
    graph: &impl GraphView,
    path: Option<&Path>,
    config: Config,
) -> Result<MaterializedGraph, GraphError> {
    let mut node_meta = Meta::new_for_nodes();
    let mut edge_meta = Meta::new_for_edges();
    let mut graph_props_meta = Meta::new_for_graph_props();

    // Preserve property mappers from the source graph so that
    // windowed views expose the same prop mappings even for keys with no
    // values inside the window.
    // `deep_clone` doesn't copy the per-layer property presence bitset because filters can hide properties/layers.
    // Only the keys the view shows: a key it hides must not reach the new graph's schema.
    node_meta.set_metadata_mapper(
        graph
            .node_meta()
            .metadata_mapper()
            .deep_clone_ids(graph.node_visible_metadata_ids()),
    );
    node_meta.set_temporal_prop_mapper(
        graph
            .node_meta()
            .temporal_prop_mapper()
            .deep_clone_ids(graph.node_visible_temporal_prop_ids()),
    );
    edge_meta.set_metadata_mapper(
        graph
            .edge_meta()
            .metadata_mapper()
            .deep_clone_ids(graph.edge_visible_metadata_ids()),
    );
    edge_meta.set_temporal_prop_mapper(
        graph
            .edge_meta()
            .temporal_prop_mapper()
            .deep_clone_ids(graph.edge_visible_temporal_prop_ids()),
    );
    graph_props_meta.set_metadata_mapper(
        graph
            .graph_props_meta()
            .metadata_mapper()
            .deep_clone_ids(graph.metadata_ids()),
    );
    graph_props_meta.set_temporal_prop_mapper(
        graph
            .graph_props_meta()
            .temporal_prop_mapper()
            .deep_clone_ids(graph.temporal_prop_ids()),
    );

    let base_layer_meta = graph.edge_meta().layer_meta();
    let layer_meta = edge_meta.layer_meta();
    // NOTE: layers must be set in layer_meta before the TemporalGraph is initialized to
    // make sure empty layers are created.
    match graph.layer_ids() {
        LayerIds::None => {}
        LayerIds::All => {
            for name in base_layer_meta.keys().iter() {
                layer_meta.get_or_create_id(name);
            }
        }
        LayerIds::One(id) => {
            layer_meta.get_or_create_id(&base_layer_meta.get_name(id.0));
        }
        LayerIds::Multiple(ids) => {
            let all_layers = base_layer_meta.all_keys();
            for id in ids {
                layer_meta.get_or_create_id(&all_layers[id.0]);
            }
        }
    }
    node_meta.set_layer_mapper(layer_meta.deep_clone());

    let ext = Extension::new(path, config)?;
    let temporal_graph =
        TemporalGraph::new_with_meta(path, node_meta, edge_meta, graph_props_meta, ext)?;

    if let Some(earliest) = graph.earliest_time() {
        temporal_graph.update_time(earliest);
    }

    if let Some(latest) = graph.latest_time() {
        temporal_graph.update_time(latest);
    }

    temporal_graph
        .storage()
        .set_event_id(graph.core_graph().lock().read_event_id());

    let graph_storage = GraphStorage::from(Arc::new(temporal_graph));
    let materialized = graph.new_base_graph(graph_storage);

    let stream_capacity = 10;
    let (tx, rx) = crossbeam_channel::bounded::<RecordBatchMessage>(stream_capacity);

    // Use std::thread::scope rather than rayon::scope so the producer runs on its own OS thread.
    // With rayon::scope on a single-thread pool, the main thread blocking on rx.recv() would starve the spawned producer.
    std::thread::scope(|scope| {
        let producer_tx = tx.clone();
        let producer_handle: std::thread::ScopedJoinHandle<'_, Result<(), GraphError>> = scope
            .spawn(move || {
                let make_sink_factory = |kind| {
                    let tx = producer_tx.clone();
                    move |_, _, _| Ok(ChannelRecordBatchSink::new(tx.clone(), kind))
                };

                // EdgesD must run before EdgesC: edges that exist only via
                // deletions (e.g. in a windowed persistent graph) aren't
                // produced by EdgesT, so the deletion pass is what
                // materializes them. The edge-metadata loader then expects
                // every layer-edge it sees to already exist.
                // NodesC must run before NodesT as well.
                ENCODE_POOL.install(|| -> Result<(), GraphError> {
                    encode_nodes_cprop(graph, make_sink_factory(RecordBatchKind::NodesC))?;
                    encode_nodes_tprop(graph, make_sink_factory(RecordBatchKind::NodesT))?;
                    encode_edge_tprop(graph, make_sink_factory(RecordBatchKind::EdgesT))?;
                    encode_edge_deletions(graph, make_sink_factory(RecordBatchKind::EdgesD))?;
                    encode_edge_cprop(graph, make_sink_factory(RecordBatchKind::EdgesC))?;
                    encode_graph_tprop(graph, make_sink_factory(RecordBatchKind::GraphT))?;
                    encode_graph_cprop(graph, make_sink_factory(RecordBatchKind::GraphC))?;
                    Ok(())
                })
            });

        drop(tx);

        let consumer_result = loop {
            let message = match rx.recv() {
                Ok(message) => message,
                Err(_) => break Ok(()), // error here means the channel is empty and disconnected
            };

            let kind = message.kind();
            let df_view = df_view_from_record_batch(message.into_batch());

            let result = match kind {
                RecordBatchKind::NodesC => {
                    let node_c_props = df_columns_except(
                        &df_view.names,
                        &[NODE_GID_COL, NODE_VID_COL, TYPE_COL, TYPE_ID_COL],
                    );
                    let node_c_props_refs =
                        node_c_props.iter().map(String::as_str).collect::<Vec<_>>();

                    LOAD_POOL.install(|| {
                        load_node_props_from_df(
                            df_view,
                            NODE_GID_COL,
                            None,
                            Some(TYPE_COL),
                            None,
                            None,
                            &node_c_props_refs,
                            None,
                            &materialized,
                            true,
                            None,
                            None,
                        )
                    })
                }
                RecordBatchKind::NodesT => {
                    let node_t_props = df_columns_except(
                        &df_view.names,
                        &[
                            NODE_GID_COL,
                            NODE_VID_COL,
                            TYPE_COL,
                            TIME_COL,
                            SECONDARY_INDEX_COL,
                            LAYER_COL,
                            LAYER_ID_COL,
                        ],
                    );
                    let node_t_props_refs =
                        node_t_props.iter().map(String::as_str).collect::<Vec<_>>();

                    // don't pass node layer ids because the graph may be filtered/windowed,
                    // and any missing layer would introduce gaps in the layer mappers
                    LOAD_POOL.install(|| {
                        load_nodes_from_df(
                            df_view,
                            TIME_COL,
                            Some(SECONDARY_INDEX_COL),
                            NODE_GID_COL,
                            &node_t_props_refs,
                            &[],
                            None,
                            None,
                            Some(TYPE_COL),
                            &materialized,
                            true,
                            None,
                            Some(LAYER_COL),
                            None,
                        )
                    })
                }
                RecordBatchKind::EdgesT => {
                    let edge_t_props = df_columns_except(
                        &df_view.names,
                        &[
                            TIME_COL,
                            SECONDARY_INDEX_COL,
                            SRC_VID_COL,
                            SRC_GID_COL,
                            DST_VID_COL,
                            DST_GID_COL,
                            EDGE_COL_ID,
                            LAYER_COL,
                            LAYER_ID_COL,
                        ],
                    );
                    let edge_t_props_refs =
                        edge_t_props.iter().map(String::as_str).collect::<Vec<_>>();

                    LOAD_POOL.install(|| {
                        load_edges_from_df(
                            df_view,
                            ColumnNames::new(
                                TIME_COL,
                                Some(SECONDARY_INDEX_COL),
                                SRC_GID_COL,
                                DST_GID_COL,
                                Some(LAYER_COL),
                            ),
                            true,
                            &edge_t_props_refs,
                            &[],
                            None,
                            None,
                            &materialized,
                            false,
                        )
                    })
                }
                RecordBatchKind::EdgesC => {
                    let edge_c_props = df_columns_except(
                        &df_view.names,
                        &[
                            SRC_VID_COL,
                            SRC_GID_COL,
                            DST_VID_COL,
                            DST_GID_COL,
                            EDGE_COL_ID,
                            LAYER_COL,
                        ],
                    );
                    let edge_c_props_refs =
                        edge_c_props.iter().map(String::as_str).collect::<Vec<_>>();

                    LOAD_POOL.install(|| {
                        load_edge_props_from_df(
                            df_view,
                            ColumnNames::new("", None, SRC_GID_COL, DST_GID_COL, Some(LAYER_COL)),
                            true,
                            &edge_c_props_refs,
                            None,
                            None,
                            &materialized,
                        )
                    })
                }
                RecordBatchKind::EdgesD => LOAD_POOL.install(|| {
                    load_edge_deletions_from_df(
                        df_view,
                        ColumnNames::new(
                            TIME_COL,
                            Some(SECONDARY_INDEX_COL),
                            SRC_GID_COL,
                            DST_GID_COL,
                            Some(LAYER_COL),
                        ),
                        true,
                        None,
                        &materialized,
                    )
                }),
                RecordBatchKind::GraphT => {
                    let graph_t_props =
                        df_columns_except(&df_view.names, &[TIME_COL, SECONDARY_INDEX_COL]);
                    let graph_t_props_refs =
                        graph_t_props.iter().map(String::as_str).collect::<Vec<_>>();

                    LOAD_POOL.install(|| {
                        load_graph_props_from_df(
                            df_view,
                            TIME_COL,
                            Some(SECONDARY_INDEX_COL),
                            Some(&graph_t_props_refs),
                            None,
                            &materialized,
                        )
                    })
                }
                RecordBatchKind::GraphC => {
                    let graph_c_props = df_columns_except(&df_view.names, &[TIME_COL]);
                    let graph_c_props_refs =
                        graph_c_props.iter().map(String::as_str).collect::<Vec<_>>();

                    LOAD_POOL.install(|| {
                        load_graph_props_from_df(
                            df_view,
                            TIME_COL,
                            None,
                            None,
                            Some(&graph_c_props_refs),
                            &materialized,
                        )
                    })
                }
            };

            if let Err(err) = result {
                break Err(err);
            }
        };
        consumer_result?;

        drop(rx);

        producer_handle.join().unwrap_or_else(|e| {
            Err(GraphError::IOErrorMsg(format!(
                "Producer thread panicked: {:?}",
                panic_message(&e)
            )))
        })?;

        Ok::<_, GraphError>(())
    })?; // std::thread::scope

    Ok(materialized)
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "<non-string panic payload>"
    }
}

impl<'graph, G: GraphView + 'graph> GraphViewOps<'graph> for G {
    fn edges(&self) -> Edges<'graph, Self> {
        edges_inner(self, true)
    }

    fn edges_unlocked(&self) -> Edges<'graph, Self> {
        edges_inner(self, false)
    }

    fn nodes(&self) -> Nodes<'graph, Self> {
        let graph = self.clone();
        Nodes::new(graph)
    }

    fn materialize(&self) -> Result<MaterializedGraph, GraphError> {
        materialize_impl(self, None, self.core_graph().extension().config().clone())
    }

    #[cfg(feature = "io")]
    fn materialize_at_with_config(
        &self,
        path: &(impl GraphPaths + ?Sized),
        args: Args,
    ) -> Result<MaterializedGraph, GraphError> {
        if Extension::disk_storage_enabled() {
            path.init()?;

            let graph_path = path.graph_path()?;
            let graph = materialize_impl(self, Some(graph_path.as_ref()), args.into())?;
            let meta = GraphFolderMetadata {
                path: path.relative_graph_path()?,
                meta: build_graph_metadata(&graph),
                src_version: None,
                src_event_id: None,
            };

            path.write_graph_meta(meta)?;
            Ok(graph)
        } else {
            Err(GraphError::DiskGraphNotEnabled)
        }
    }

    fn subgraph<I: IntoIterator<Item = V>, V: AsNodeRef>(&self, nodes: I) -> NodeSubgraph<G> {
        NodeSubgraph::new(self.clone(), nodes)
    }

    fn cache_view(&self) -> CachedView<G> {
        CachedView::new(self.clone())
    }

    fn valid(&self) -> ValidGraph<Self> {
        ValidGraph::new(self.clone())
    }

    fn subgraph_node_types<I: IntoIterator<Item = V>, V: AsRef<str>>(
        &self,
        node_types: I,
    ) -> NodeFilteredGraph<Self, NodeTypeFilterOp> {
        NodeFilteredGraph::new(
            self.clone(),
            NodeTypeFilterOp::from_values(node_types, self),
        )
    }

    fn exclude_nodes<I: IntoIterator<Item = V>, V: AsNodeRef>(&self, nodes: I) -> NodeSubgraph<G> {
        let _layer_ids = self.layer_ids();

        let nodes_to_exclude: FxHashSet<VID> = nodes
            .into_iter()
            .flat_map(|v| (&self).node(v).map(|v| v.node))
            .collect();

        let nodes_to_include = self
            .nodes()
            .into_iter()
            .filter(|node| !nodes_to_exclude.contains(&node.node))
            .map(|node| node.node);

        NodeSubgraph::new(self.clone(), nodes_to_include)
    }

    fn exclude_properties(&self, redaction: &PropertyRedaction) -> PropertyRedactedGraph<G> {
        PropertyRedactedGraph::new(self.clone(), redaction)
    }

    /// Return all the layer ids in the graph
    fn unique_layers(&self) -> BoxedIter<ArcStr> {
        self.get_layer_names_from_ids(self.layer_ids())
    }

    /// Get the `EventTime` of the earliest activity in the graph.
    #[inline]
    fn earliest_time(&self) -> Option<EventTime> {
        if self.layer_ids().is_all() && !self.filtered() {
            self.earliest_time_global().map(EventTime::start)
        } else {
            let parallel = time_bounds::parallel_time_bounds();
            let nodes = time_bounds::worth_indexing(self)
                .then(|| time_bounds::indexed_bound(self, time_bounds::Bound::Earliest, parallel))
                .flatten()
                .unwrap_or_else(|| {
                    let times = self.nodes().earliest_time();
                    if parallel {
                        times.par_iter_values().flatten().min()
                    } else {
                        times.iter_values().flatten().min()
                    }
                });
            self.properties()
                .temporal()
                .values()
                .flat_map(|prop| prop.history().earliest_time())
                .min()
                .into_iter()
                .chain(nodes)
                .min()
        }
    }

    /// Get the `EventTime` of the latest activity in the graph.
    #[inline]
    fn latest_time(&self) -> Option<EventTime> {
        if self.layer_ids().is_all() && !self.filtered() {
            let event_id = self.read_event_id();
            self.latest_time_global()
                .map(|t| EventTime::new(t, event_id))
        } else {
            let parallel = time_bounds::parallel_time_bounds();
            let nodes = time_bounds::worth_indexing(self)
                .then(|| time_bounds::indexed_bound(self, time_bounds::Bound::Latest, parallel))
                .flatten()
                .unwrap_or_else(|| {
                    let times = self.nodes().latest_time();
                    if parallel {
                        times.par_iter_values().flatten().max()
                    } else {
                        times.iter_values().flatten().max()
                    }
                });
            self.properties()
                .temporal()
                .values()
                .flat_map(|prop| prop.history().latest_time())
                .max()
                .into_iter()
                .chain(nodes)
                .max()
        }
    }

    #[inline]
    fn count_nodes(&self) -> usize {
        if !self.filtered_inner() {
            if let Some(count) = self.node_count() {
                return count;
            }
        }
        let (node_list, trusted) = self.trusted_node_list();
        if trusted {
            match node_list {
                NodeList::All => self.unfiltered_num_nodes(self.layer_ids()),
                NodeList::NodeTypeIdx { types } => {
                    self.core_graph().node_type_index().entry(&types).len()
                }
                NodeList::List { elems } => elems.len(),
            }
        } else {
            match node_list {
                NodeList::All => self
                    .core_nodes()
                    .as_ref()
                    .par_iter()
                    .filter(|node| self.filter_node(*node))
                    .count(),
                node_list @ NodeList::NodeTypeIdx { .. } => {
                    let nodes = self.core_nodes();
                    node_list
                        .nodes_par_iter(self.core_graph())
                        .filter(|node| self.filter_node(nodes.node_entry(*node)))
                        .count()
                }
                NodeList::List { elems } => {
                    let nodes = self.core_nodes();
                    elems
                        .par_iter()
                        .filter(|(_, node)| self.filter_node(nodes.node_entry(*node)))
                        .count()
                }
            }
        }
    }

    #[inline]
    fn count_edges(&self) -> usize {
        if !self.filtered_inner() {
            if let Some(count) = self.edge_count() {
                return count;
            }
        }
        if self.filtered() {
            let edges = self.core_edges();
            let edges = edges.as_ref();
            // a domain, not an answer: every listed edge is still checked
            if let EdgeList::List { elems } = self.edge_list() {
                return elems
                    .into_par_iter()
                    .filter(|eid| self.filter_edge(edges.edge(*eid, Dir::Out).as_ref()))
                    .count();
            }
            edges
                .par_iter(self.layer_ids())
                .filter(|e| self.filter_edge(e.as_ref()))
                .count()
        } else {
            self.unfiltered_num_edges(self.layer_ids())
        }
    }

    fn count_temporal_edges(&self) -> usize {
        let core_edges = self.core_edges();
        let layer_ids = self.layer_ids();
        let edge_time_semantics = self.edge_time_semantics();
        if self.filtered() {
            let edges = core_edges.as_ref();
            // a domain, not an answer: every listed edge is still checked
            if let EdgeList::List { elems } = self.edge_list() {
                return elems
                    .into_par_iter()
                    .map(|eid| edges.edge(eid, Dir::Out))
                    .filter(|edge| self.filter_edge(edge.as_ref()))
                    .map(|edge| edge_time_semantics.edge_exploded_count(edge.as_ref(), self))
                    .sum();
            }
            edges
                .par_iter(layer_ids)
                .filter(|e| self.filter_edge(e.as_ref()))
                .map(move |edge| edge_time_semantics.edge_exploded_count(edge.as_ref(), self))
                .sum()
        } else {
            core_edges.as_ref().count_temporal_edges(layer_ids)
        }
    }

    #[inline]
    fn has_node<T: AsNodeRef>(&self, v: T) -> bool {
        if let Some(node_id) = self.internalise_node(v.as_node_ref()) {
            if self.filtered() {
                let node = self.core_node(node_id);
                self.filter_node(node.as_ref())
            } else {
                true
            }
        } else {
            false
        }
    }

    #[inline]
    fn has_edge<T: AsNodeRef>(&self, src: T, dst: T) -> bool {
        (&self).edge(src, dst).is_some()
    }

    fn node<T: AsNodeRef>(&self, v: T) -> Option<NodeView<'graph, Self>> {
        let v = v.as_node_ref();
        let vid = self.internalise_node(v)?;
        if self.filtered() {
            let core_node = self.core_node(vid);
            if !self.filter_node(core_node.as_ref()) {
                return None;
            }
        }
        Some(NodeView::new_internal(self.clone(), vid))
    }

    fn edge<T: AsNodeRef>(&self, src: T, dst: T) -> Option<EdgeView<Self>> {
        let layer_ids = self.layer_ids();
        let src = self.internalise_node(src.as_node_ref())?;
        let dst = self.internalise_node(dst.as_node_ref())?;
        let src_node = self.core_node(src);
        if self.internal_nodes_filtered()
            && !self.internal_filter_node(src_node.as_ref(), layer_ids)
        {
            return None;
        }
        let edge_ref = src_node.find_edge(dst, layer_ids)?;
        match self.filter_state() {
            FilterState::Neither => {}
            FilterState::Both
            | FilterState::BothIndependent
            | FilterState::Edges
            | FilterState::Window => {
                let edge = self.core_edge(Either::Right(edge_ref), edge_ref.dir());
                if !self.filter_edge(edge.as_ref()) {
                    return None;
                }
            }
            FilterState::Nodes => {
                let dst_node = self.core_node(dst);
                if !self.internal_filter_node(dst_node.as_ref(), layer_ids) {
                    return None;
                }
            }
        }
        Some(EdgeView::new(self.clone(), edge_ref))
    }

    fn properties(&self) -> Properties<Self> {
        Properties::new(self.clone())
    }

    fn metadata(&self) -> Metadata<'graph, Self> {
        Metadata::new(self.clone())
    }
}

pub trait StaticGraphViewOps: GraphView + 'static {}

impl<G: GraphView + 'static> StaticGraphViewOps for G {}

impl<'graph, G> InternalFilter<'graph> for G
where
    G: GraphView + 'graph,
{
    type Graph = G;
    type Filtered<Next: GraphView + 'graph + 'graph> = Next;

    fn base_graph(&self) -> &Self::Graph {
        self
    }

    fn apply_filter<Next: GraphView + 'graph + 'graph>(
        &self,
        filtered_graph: Next,
    ) -> Self::Filtered<Next> {
        filtered_graph
    }
}
