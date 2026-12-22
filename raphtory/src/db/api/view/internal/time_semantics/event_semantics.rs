use crate::db::api::{
    state::ops::FilterState,
    view::internal::{
        time_semantics::{
            filtered_edge::FilteredEdgeStorageOps,
            filtered_node::FilteredNodeStorageOps,
            index_windows::{edge_updates, index_edges, index_nodes, node_edge_events, node_props},
            time_semantics_ops::{NodeTimeSemanticsOps, NodeTimeSemanticsWindowOps},
        },
        EdgeList, EdgeTimeSemanticsOps, EdgeTimeSemanticsWindowOps, FilterOps, GraphView,
        InnerFilterOps, NodeList,
    },
};
use either::Either;
use raphtory_api::core::{
    entities::{
        properties::{prop::Prop, tprop::TPropOps},
        LayerId, LayerIds, ELID,
    },
    storage::{
        segmented_bitset::SegmentedBitset,
        timeindex::{EventTime, TimeIndexOps},
    },
    Direction,
};
use raphtory_itertools::FastMergeExt;
use raphtory_storage::graph::{
    edges::edge_storage_ops::EdgeStorageOps, graph::GraphStorage, nodes::node_ref::NodeStorageRef,
};
use std::ops::Range;
use storage::{
    api::{
        edges::EdgeRefOps,
        nodes::NodeRefOps,
        time_index::{RowQuery, WindowBitmaps},
    },
    generic_time_ops::LayerIter::WithStatic,
    EdgeEntryRef,
};

#[derive(Debug, Copy, Clone)]
pub struct EventSemantics;

fn filter_edge_impl<G: GraphView>(view: &G, edge: EdgeEntryRef, layer_ids: &LayerIds) -> bool {
    (!view.internal_edge_filtered() || view.internal_filter_edge(edge, layer_ids))
        && (!view.internal_edge_layer_filtered()
            || view.edge_filter_includes_edge_layer_filter()
            || edge
                .layer_ids_iter(layer_ids)
                .any(|layer_id| view.internal_filter_edge_layer(edge, layer_id)))
        && (!view.internal_exploded_edge_filtered()
            || view.edge_filter_includes_exploded_edge_filter()
            || view.edge_layer_filter_includes_exploded_edge_filter()
            || {
                let eid = edge.edge_id();
                edge.additions_iter(layer_ids).any(|(layer_id, additions)| {
                    additions.iter().any(|t| {
                        view.internal_filter_exploded_edge(
                            eid.into_layer_addition(layer_id, edge.dir()),
                            t,
                            layer_ids,
                        )
                    })
                })
            })
}
fn node_has_valid_edges<'a, G: GraphView + 'a>(
    node: NodeStorageRef<'a>,
    view: &'a G,
    layer_ids: &'a LayerIds,
    dir: Direction,
) -> bool {
    let mut iter = node.edges_iter(layer_ids, dir);
    match view.filter_state() {
        FilterState::Neither => true,
        FilterState::Both => {
            let edges = view.core_edges();
            let nodes = view.core_nodes();
            iter.any(|e| {
                view.internal_filter_node(nodes.node_entry(e.remote()), layer_ids)
                    && filter_edge_impl(view, edges.edge(Either::Right(e), e.dir()), layer_ids)
            })
        }
        FilterState::Nodes | FilterState::BothIndependent | FilterState::Window => {
            let nodes = view.core_nodes();
            iter.any(|e| view.internal_filter_node(nodes.node_entry(e.remote()), layer_ids))
        }
        FilterState::Edges => {
            let edges = view.core_edges();
            iter.any(|e| filter_edge_impl(view, edges.edge(Either::Right(e), e.dir()), layer_ids))
        }
    }
}

impl NodeTimeSemanticsOps for EventSemantics {
    fn node_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        node.history(&view, view.layer_ids()).first()
    }

    fn node_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        node.history(&view, view.layer_ids()).last()
    }

    fn node_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        node.history(view, layer_ids).iter()
    }

    fn node_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        node.history(view, layer_ids).iter_rev()
    }

    fn node_edge_history_count<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> usize {
        node.history(&view, view.layer_ids()).edge_history().len()
    }

    fn node_edge_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        node.edge_history(view, layer_ids).history()
    }

    fn node_edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        node.edge_history(view, layer_ids).history_rev()
    }

    fn node_updates<'graph>(
        self,
        node: NodeStorageRef<'graph>,
        layer_ids: &'graph LayerIds,
        prop_ids: &'graph [usize],
    ) -> impl Iterator<Item = (EventTime, LayerId, Vec<(usize, Prop)>)> + Send + Sync + 'graph {
        node.layer_ids_iter(WithStatic(layer_ids))
            .flat_map(move |layer_id| {
                node.t_prop_rows(None, prop_ids, layer_id)
                    .map(move |(t, row)| (t, layer_id, row))
            })
    }

    #[inline]
    fn node_valid<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> bool {
        let fs = view.filter_state();
        if matches!(fs, FilterState::Neither) || view.node_and_edge_filters_independent() {
            // just node filtering is enough, any node that passes the filter is valid
            return true;
        }

        // nodes with explicit additions are always valid
        let layers = view.layer_ids();
        let has_history = !node.node_additions(WithStatic(layers)).is_empty();
        if has_history {
            return true;
        }

        // otherwise need to check if the node has valid edge updates
        node_has_valid_edges(node, &view, layers, Direction::OUT)
            || node_has_valid_edges(node, &view, layers, Direction::IN)
        // !node.history(&view, view.layer_ids()).is_empty()
    }

    fn node_tprop_iter<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        node.filtered_tprops(view, prop_id)
            .map(|p| p.iter())
            .fast_merge_by(|(a, _), (b, _)| a <= b)
    }

    fn node_tprop_iter_rev<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        node.filtered_tprops(view, prop_id)
            .map(|p| p.iter_rev())
            .fast_merge_by(|(a, _), (b, _)| a >= b)
    }

    fn node_tprop_last<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> Option<(EventTime, Prop)> {
        node.filtered_tprops(view, prop_id)
            .filter_map(|prop| prop.last())
            .max_by_key(|(t, _)| *t)
    }

    fn node_tprop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<(EventTime, Prop)> {
        node.filtered_tprops(view, prop_id)
            .filter_map(|prop| prop.last_before(t.next()))
            .max_by_key(|(t, _)| *t)
    }

    fn node_index_rows(
        &self,
        _core: &GraphStorage,
        _layers: &LayerIds,
        _own: &NodeList,
    ) -> Option<SegmentedBitset> {
        None
    }
}

impl NodeTimeSemanticsWindowOps for EventSemantics {
    fn node_earliest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        node.history(&view, view.layer_ids()).range(w).first()
    }

    fn node_latest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        node.history(&view, view.layer_ids()).range(w).last()
    }

    fn node_history_window<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        node.history(view, layer_ids).range(w).iter()
    }

    fn node_history_window_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        node.history(view, layer_ids).range(w).iter_rev()
    }

    fn node_edge_history_count_window<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> usize {
        node.history(&view, view.layer_ids())
            .range(w)
            .edge_history()
            .len()
    }

    fn node_edge_history_window<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        node.edge_history(view, layer_ids).range(w).history()
    }

    fn node_edge_history_rev_window<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        node.edge_history(view, layer_ids).range(w).history_rev()
    }

    fn node_updates_window<'graph>(
        self,
        node: NodeStorageRef<'graph>,
        w: Range<EventTime>,
        layer_ids: &'graph LayerIds,
        prop_ids: &'graph [usize],
    ) -> impl Iterator<Item = (EventTime, LayerId, Vec<(usize, Prop)>)> + Send + Sync + 'graph {
        node.layer_ids_iter(WithStatic(layer_ids))
            .flat_map(move |layer_id| {
                node.t_prop_rows(Some(w.clone()), prop_ids, layer_id)
                    .map(move |(t, row)| (t, layer_id, row))
            })
    }

    fn node_valid_window<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> bool {
        node.history(&view, view.layer_ids()).active(w)
    }

    fn node_tprop_iter_window<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        node.filtered_tprops(view, prop_id)
            .map(move |p| p.iter_window(w.clone()))
            .fast_merge_by(|(a, _), (b, _)| a <= b)
    }

    fn node_tprop_iter_window_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        node.filtered_tprops(view, prop_id)
            .map(move |p| p.iter_window_rev(w.clone()))
            .fast_merge_by(|(a, _), (b, _)| a >= b)
    }

    fn node_tprop_last_window<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> Option<(EventTime, Prop)> {
        node.filtered_tprops(view, prop_id)
            .filter_map(|prop| prop.last_window(w.clone()))
            .max_by_key(|(t, _)| *t)
    }

    fn node_tprop_last_at_window<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        t: EventTime,
        w: Range<EventTime>,
    ) -> Option<(EventTime, Prop)> {
        if w.contains(&t) {
            node.filtered_tprops(view, prop_id)
                .filter_map(|prop| prop.last_window(w.start..t.next()))
                .max_by_key(|(t, _)| *t)
        } else {
            None
        }
    }

    fn node_index_rows_window(
        &self,
        core: &GraphStorage,
        layers: &LayerIds,
        w: Range<EventTime>,
    ) -> Option<WindowBitmaps> {
        index_nodes(core, layers, w, |segment, w| {
            let inside = RowQuery::In(w);
            let mut rows = node_props(segment, layers, &inside);
            rows |= node_edge_events(segment, layers, &inside);
            rows
        })
    }
}

impl EdgeTimeSemanticsOps for EventSemantics {
    fn handle_edge_update_filter<G: GraphView>(
        &self,
        t: EventTime,
        eid: ELID,
        view: G,
    ) -> Option<(EventTime, ELID)> {
        view.filter_exploded_edge_inner(eid, t).then_some((t, eid))
    }

    fn include_edge<G: GraphView>(&self, edge: EdgeEntryRef, view: G, layer_id: LayerId) -> bool {
        !edge.filtered_additions(layer_id, &view).is_empty()
            || !edge.filtered_deletions(layer_id, &view).is_empty()
    }

    fn include_exploded_edge<G: GraphView>(&self, eid: ELID, t: EventTime, view: G) -> bool {
        view.layer_ids().contains(&eid.layer())
            && view.internal_filter_exploded_edge(eid, t, view.layer_ids())
            && (view.exploded_filter_independent() || {
                let edge = view.core_edge(Either::Left(eid.eid()), eid.dir());
                (view.exploded_edge_filter_includes_edge_layer_filter()
                    || view.internal_filter_edge_layer(edge.as_ref(), eid.layer()))
                    && (view.exploded_edge_filter_includes_edge_filter()
                        || view.edge_layer_filter_includes_edge_filter()
                        || view.internal_filter_edge(edge.as_ref(), view.layer_ids()))
                    && view.filter_edge_from_nodes(edge.as_ref())
            })
    }

    fn edge_history<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_additions_iter(view, layer_ids)
            .map(|(layer_id, additions)| additions.iter().map(move |t| (t, layer_id)))
            .fast_merge()
    }

    fn edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_additions_iter(view, layer_ids)
            .map(|(layer_id, additions)| additions.iter_rev().map(move |t| (t, layer_id)))
            .fast_merge_by(|a, b| a >= b)
    }

    fn edge_exploded_count<'graph, G: GraphView + 'graph>(
        &self,
        edge: EdgeEntryRef,
        view: G,
    ) -> usize {
        edge.filtered_additions_iter(&view, view.layer_ids())
            .map(|(_, additions)| additions.len())
            .sum()
    }

    fn edge_exploded<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.edge_history(e, view, layer_ids)
    }

    fn edge_layers<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = LayerId> + Send + Sync + 'graph {
        if view.filtered() {
            Either::Left(e.filtered_updates_iter(view, layer_ids).filter_map(
                move |(layer_id, additions, deletions)| {
                    if additions.is_empty() && deletions.is_empty() {
                        None
                    } else {
                        Some(layer_id)
                    }
                },
            ))
        } else {
            Either::Right(e.layer_ids_iter(layer_ids))
        }
    }

    fn edge_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        e.filtered_additions_iter(&view, view.layer_ids())
            .filter_map(|(_, additions)| additions.first())
            .chain(
                e.filtered_deletions_iter(&view, view.layer_ids())
                    .filter_map(|(_, deletions)| deletions.first()),
            )
            .min()
    }

    fn edge_exploded_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        view.internal_filter_exploded_edge(
            e.eid().into_layer_addition(layer, e.dir()),
            t,
            view.layer_ids(),
        )
        .then_some(t)
    }

    fn edge_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        e.filtered_additions_iter(&view, view.layer_ids())
            .filter_map(|(_, additions)| additions.last())
            .chain(
                e.filtered_deletions_iter(&view, view.layer_ids())
                    .filter_map(|(_, deletions)| deletions.last()),
            )
            .max()
    }

    fn edge_exploded_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        self.edge_exploded_earliest_time(e, view, t, layer)
    }

    fn edge_deletion_history<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        e.filtered_deletions_iter(view, layer_ids)
            .map(|(layer_id, t)| t.iter().map(move |t| (t, layer_id)))
            .fast_merge()
    }

    fn edge_deletion_history_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        e.filtered_deletions_iter(view, layer_ids)
            .map(|(layer_id, t)| t.iter_rev().map(move |t| (t, layer_id)))
            .fast_merge_by(|(t1, _), (t2, _)| t1 >= t2)
    }

    /// An edge is valid with event semantics if it has at least one addition event in the current view
    fn edge_is_valid<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        e.filtered_additions_iter(&view, view.layer_ids())
            .any(|(_, additions)| !additions.is_empty())
    }

    /// An edge is deleted with event semantics if it has at least one deletion event in the current view
    fn edge_is_deleted<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        e.filtered_deletions_iter(&view, view.layer_ids())
            .any(|(_, deletions)| !deletions.is_empty())
    }

    /// An edge is valid with event semantics if it has at least one event in the current view
    fn edge_is_active<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        self.edge_is_valid(e, &view) || self.edge_is_deleted(e, &view)
    }

    fn edge_is_active_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        view.internal_filter_exploded_edge(
            e.eid().into_layer_addition(layer, e.dir()),
            t,
            view.layer_ids(),
        )
    }

    /// An exploded edge is valid with event semantics if it is active
    /// (i.e., it's corresponding event is part of the view)
    fn edge_is_valid_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        self.edge_is_active_exploded(e, view, t, layer)
    }

    fn edge_exploded_deletion<'graph, G: GraphView + 'graph>(
        &self,
        _e: EdgeEntryRef<'graph>,
        _view: G,
        _t: EventTime,
        _layer: LayerId,
    ) -> Option<EventTime> {
        None
    }

    fn temporal_edge_prop_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        prop_id: usize,
        t: EventTime,
        layer_id: LayerId,
    ) -> Option<Prop> {
        let eid = e.eid();
        if view.internal_filter_exploded_edge(
            eid.into_layer_addition(layer_id, e.dir()),
            t,
            view.layer_ids(),
        ) {
            e.temporal_prop_layer(layer_id, prop_id).at(&t)
        } else {
            None
        }
    }

    fn temporal_edge_prop_exploded_last_at<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        edge_time: EventTime,
        layer_id: LayerId,
        prop_id: usize,
        at: EventTime,
    ) -> Option<Prop> {
        if at == edge_time {
            self.temporal_edge_prop_exploded(e, view, prop_id, edge_time, layer_id)
        } else {
            None
        }
    }

    fn temporal_edge_prop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<Prop> {
        e.filtered_temporal_prop_iter(prop_id, &view, view.layer_ids())
            .filter_map(|(_, prop)| prop.last_before(t.next()))
            .max_by(|(t1, _), (t2, _)| t1.cmp(t2))
            .map(|(_, v)| v)
    }

    fn temporal_edge_prop_last<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        e.filtered_temporal_prop_iter(prop_id, &view, view.layer_ids())
            .filter_map(|(_, prop)| prop.last())
            .max_by(|(t1, _), (t2, _)| t1.cmp(t2))
            .map(|(_, v)| v)
    }

    fn temporal_edge_prop_hist<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        e.filtered_temporal_prop_iter(prop_id, view, layer_ids)
            .map(|(layer_id, prop)| prop.iter().map(move |(t, v)| (t, layer_id, v)))
            .fast_merge_by(|(t1, _, _), (t2, _, _)| t1 <= t2)
    }

    fn temporal_edge_prop_hist_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        e.filtered_temporal_prop_iter(prop_id, view, layer_ids)
            .map(|(layer_id, prop)| {
                prop.iter_inner_rev(None)
                    .map(move |(t, v)| (t, layer_id, v))
            })
            .fast_merge_by(|(t1, _, _), (t2, _, _)| t1 >= t2)
    }

    fn edge_metadata<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        let layer_filter = |layer| {
            view.internal_filter_edge_layer(e, layer)
                && !e.filtered_additions(layer, &view).is_empty()
        };
        e.filtered_edge_metadata(&view, prop_id, layer_filter)
    }

    fn edge_index_rows(
        &self,
        _core: &GraphStorage,
        _layers: &LayerIds,
        _own: &EdgeList,
    ) -> Option<SegmentedBitset> {
        None
    }
}

impl EdgeTimeSemanticsWindowOps for EventSemantics {
    fn include_edge_window<G: GraphView>(
        &self,
        edge: EdgeEntryRef,
        view: G,
        layer_id: LayerId,
        w: Range<EventTime>,
    ) -> bool {
        edge.filtered_additions(layer_id, &view).active(w.clone())
            || edge.filtered_deletions(layer_id, &view).active(w)
    }

    fn include_exploded_edge_window<G: GraphView>(
        &self,
        elid: ELID,
        t: EventTime,
        view: G,
        w: Range<EventTime>,
    ) -> bool {
        w.contains(&t) && self.include_exploded_edge(elid, t, view)
    }

    fn edge_history_window<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_additions_iter(view, layer_ids)
            .map(move |(layer_id, additions)| {
                additions
                    .range(w.clone())
                    .iter()
                    .map(move |t| (t, layer_id))
            })
            .fast_merge()
    }

    fn edge_history_window_rev<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_additions_iter(view, layer_ids)
            .map(move |(layer_id, additions)| {
                additions
                    .range(w.clone())
                    .iter_rev()
                    .map(move |t| (t, layer_id))
            })
            .fast_merge_by(|a, b| a >= b)
    }

    fn edge_exploded_count_window<'graph, G: GraphView + 'graph>(
        &self,
        edge: EdgeEntryRef,
        view: G,
        w: Range<EventTime>,
    ) -> usize {
        edge.filtered_additions_iter(&view, view.layer_ids())
            .map(|(_, additions)| additions.range(w.clone()).len())
            .sum()
    }

    fn edge_window_exploded<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.edge_history_window(e, view, layer_ids, w)
    }

    fn edge_window_layers<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = LayerId> + Send + Sync + 'graph {
        e.filtered_updates_iter(view, layer_ids).filter_map(
            move |(layer_id, additions, deletions)| {
                (additions.active(w.clone()) || deletions.active(w.clone())).then_some(layer_id)
            },
        )
    }

    fn edge_earliest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        e.filtered_additions_iter(&view, view.layer_ids())
            .filter_map(|(_, additions)| additions.range(w.clone()).first())
            .chain(
                e.filtered_deletions_iter(&view, view.layer_ids())
                    .filter_map(|(_, deletions)| deletions.range(w.clone()).first()),
            )
            .min()
    }

    fn edge_exploded_earliest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        if !w.contains(&t) {
            return None;
        }
        self.edge_exploded_earliest_time(e, view, t, layer)
    }

    fn edge_latest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        e.filtered_additions_iter(&view, view.layer_ids())
            .filter_map(|(_, additions)| additions.range(w.clone()).last())
            .chain(
                e.filtered_deletions_iter(&view, view.layer_ids())
                    .filter_map(|(_, deletions)| deletions.range(w.clone()).last()),
            )
            .max()
    }

    fn edge_exploded_latest_time_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
        w: Range<EventTime>,
    ) -> Option<EventTime> {
        self.edge_exploded_earliest_time_window(e, view, t, layer, w)
    }

    fn edge_deletion_history_window<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_deletions_iter(view, layer_ids)
            .map(move |(layer_id, additions)| {
                additions
                    .range(w.clone())
                    .iter()
                    .map(move |t| (t, layer_id))
            })
            .fast_merge()
    }

    fn edge_deletion_history_window_rev<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        edge.filtered_deletions_iter(view, layer_ids)
            .map(move |(layer_id, additions)| {
                additions
                    .range(w.clone())
                    .iter_rev()
                    .map(move |t| (t, layer_id))
            })
            .fast_merge_by(|(t1, _), (t2, _)| t1 >= t2)
    }

    /// An edge is valid in a window with event semantics if it has at least one addition event in the current view in the window
    fn edge_is_valid_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> bool {
        e.filtered_additions_iter(&view, view.layer_ids())
            .any(|(_, additions)| !additions.range(w.clone()).is_empty())
    }

    /// An edge is deleted in a window with event semantics if it has at least one deletion event in the current view in the window
    fn edge_is_deleted_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> bool {
        e.filtered_deletions_iter(&view, view.layer_ids())
            .any(|(_, deletions)| !deletions.range(w.clone()).is_empty())
    }

    /// An edge is active in a window with event semantics if it has at least one event in the current view in the window
    fn edge_is_active_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        w: Range<EventTime>,
    ) -> bool {
        self.edge_is_valid_window(e, &view, w.clone()) || self.edge_is_deleted_window(e, &view, w)
    }

    fn edge_is_active_exploded_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
        w: Range<EventTime>,
    ) -> bool {
        w.contains(&t)
            && view.internal_filter_exploded_edge(
                e.eid().into_layer_addition(layer, e.dir()),
                t,
                view.layer_ids(),
            )
    }

    /// An exploded edge is valid with event semantics if it is active
    /// (i.e., it's corresponding event is part of the view)
    fn edge_is_valid_exploded_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
        w: Range<EventTime>,
    ) -> bool {
        self.edge_is_active_exploded_window(e, view, t, layer, w)
    }

    fn edge_exploded_deletion_window<'graph, G: GraphView + 'graph>(
        &self,
        _e: EdgeEntryRef<'graph>,
        _view: G,
        _t: EventTime,
        _layer: LayerId,
        _w: Range<EventTime>,
    ) -> Option<EventTime> {
        None
    }

    fn temporal_edge_prop_exploded_last_at_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        edge_time: EventTime,
        layer_id: LayerId,
        prop_id: usize,
        at: EventTime,
        w: Range<EventTime>,
    ) -> Option<Prop> {
        if edge_time == at && w.contains(&edge_time) {
            self.temporal_edge_prop_exploded(e, view, prop_id, edge_time, layer_id)
        } else {
            None
        }
    }

    fn temporal_edge_prop_exploded_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
        layer_id: LayerId,
        w: Range<EventTime>,
    ) -> Option<Prop> {
        if w.contains(&t) {
            self.temporal_edge_prop_exploded(e, view, prop_id, t, layer_id)
        } else {
            None
        }
    }

    fn temporal_edge_prop_last_at_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
        w: Range<EventTime>,
    ) -> Option<Prop> {
        if w.contains(&t) {
            e.filtered_temporal_prop_iter(prop_id, &view, view.layer_ids())
                .filter_map(|(_, prop)| prop.last_before(t.next()).filter(|(t, _)| w.contains(t)))
                .max_by(|(t1, _), (t2, _)| t1.cmp(t2))
                .map(|(_, v)| v)
        } else {
            None
        }
    }

    fn temporal_edge_prop_last_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> Option<Prop> {
        e.filtered_temporal_prop_iter(prop_id, &view, view.layer_ids())
            .filter_map(|(_, prop)| prop.last_window(w.clone()))
            .max_by(|(t1, _), (t2, _)| t1.cmp(t2))
            .map(|(_, v)| v)
    }

    fn temporal_edge_prop_hist_window<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        e.filtered_temporal_prop_iter(prop_id, view, layer_ids)
            .map(move |(layer_id, prop)| {
                prop.iter_window(w.clone())
                    .map(move |(t, v)| (t, layer_id, v))
            })
            .fast_merge_by(|(t1, _, _), (t2, _, _)| t1 <= t2)
    }

    fn temporal_edge_prop_hist_window_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        e.filtered_temporal_prop_iter(prop_id, view, layer_ids)
            .map(move |(layer_id, prop)| {
                prop.iter_window_rev(w.clone())
                    .map(move |(t, v)| (t, layer_id, v))
            })
            .fast_merge_by(|(t1, _, _), (t2, _, _)| t1 >= t2)
    }

    fn edge_metadata_window<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        w: Range<EventTime>,
    ) -> Option<Prop> {
        let layer_filter = |layer| {
            !e.filtered_additions(layer, &view)
                .range(w.clone())
                .is_empty()
        };
        e.filtered_edge_metadata(&view, prop_id, layer_filter)
    }

    fn edge_index_rows_window(
        &self,
        core: &GraphStorage,
        layers: &LayerIds,
        w: Range<EventTime>,
    ) -> Option<WindowBitmaps> {
        index_edges(core, layers, w, |segment, w| {
            edge_updates(segment, layers, &RowQuery::In(w))
        })
    }
}
