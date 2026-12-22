use crate::db::api::view::internal::{
    time_semantics::{
        base_time_semantics::BaseTimeSemantics,
        index_windows::{verified_edges, verified_nodes},
        time_semantics_ops::{NodeTimeSemanticsOps, NodeTimeSemanticsWindowOps},
    },
    EdgeList, EdgeTimeSemanticsOps, EdgeTimeSemanticsWindowOps, GraphView, NodeList,
};
use raphtory_api::core::{
    entities::{properties::prop::Prop, LayerId, LayerIds, ELID},
    storage::segmented_bitset::SegmentedBitset,
    storage::timeindex::EventTime,
};
use raphtory_storage::graph::{graph::GraphStorage, nodes::node_ref::NodeStorageRef};
use std::ops::Range;
use storage::EdgeEntryRef;

#[derive(Clone, Debug)]
pub struct WindowTimeSemantics {
    pub(super) semantics: BaseTimeSemantics,
    pub(super) window: Range<EventTime>,
}

impl WindowTimeSemantics {
    pub fn window(self, w: Range<EventTime>) -> Self {
        let start = self.window.start.max(w.start);
        let end = self.window.end.min(w.end).max(start);
        WindowTimeSemantics {
            window: start..end,
            ..self
        }
    }
}

impl NodeTimeSemanticsOps for WindowTimeSemantics {
    #[inline]
    fn node_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        self.semantics
            .node_earliest_time_window(node, view, self.window.clone())
    }

    #[inline]
    fn node_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        self.semantics
            .node_latest_time_window(node, view, self.window.clone())
    }

    #[inline]
    fn node_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        self.semantics
            .node_history_window(node, view, layer_ids, self.window.clone())
    }

    #[inline]
    fn node_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        self.semantics
            .node_history_window_rev(node, view, layer_ids, self.window.clone())
    }

    #[inline]
    fn node_edge_history_count<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> usize {
        self.semantics
            .node_edge_history_count_window(node, view, self.window.clone())
    }

    #[inline]
    fn node_edge_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        self.semantics
            .node_edge_history_window(node, view, layer_ids, self.window.clone())
    }

    #[inline]
    fn node_edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        self.semantics
            .node_edge_history_rev_window(node, view, layer_ids, self.window.clone())
    }

    #[inline]
    fn node_updates<'graph>(
        self,
        node: NodeStorageRef<'graph>,
        layer_ids: &'graph LayerIds,
        prop_ids: &'graph [usize],
    ) -> impl Iterator<Item = (EventTime, LayerId, Vec<(usize, Prop)>)> + Send + Sync + 'graph {
        self.semantics
            .node_updates_window(node, self.window.clone(), layer_ids, prop_ids)
    }

    #[inline]
    fn node_valid<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> bool {
        self.semantics
            .node_valid_window(node, view, self.window.clone())
    }

    #[inline]
    fn node_tprop_iter<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        self.semantics
            .node_tprop_iter_window(node, view, prop_id, self.window.clone())
    }

    #[inline]
    fn node_tprop_iter_rev<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        self.semantics
            .node_tprop_iter_window_rev(node, view, prop_id, self.window.clone())
    }

    fn node_tprop_last<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> Option<(EventTime, Prop)> {
        self.semantics
            .node_tprop_last_window(node, view, prop_id, self.window.clone())
    }

    #[inline]
    fn node_tprop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<(EventTime, Prop)> {
        self.semantics
            .node_tprop_last_at_window(node, view, prop_id, t, self.window.clone())
    }

    fn node_index_rows(
        &self,
        core: &GraphStorage,
        layers: &LayerIds,
        own: &NodeList,
    ) -> Option<SegmentedBitset> {
        let candidates =
            self.semantics
                .node_index_rows_window(core, layers, self.window.clone())?;
        Some(verified_nodes(self, core, layers, own, candidates))
    }
}

impl EdgeTimeSemanticsOps for WindowTimeSemantics {
    fn handle_edge_update_filter<G: GraphView>(
        &self,
        t: EventTime,
        eid: ELID,
        view: G,
    ) -> Option<(EventTime, ELID)> {
        self.semantics.handle_edge_update_filter(t, eid, view)
    }

    fn include_edge<G: GraphView>(&self, edge: EdgeEntryRef, view: G, layer_id: LayerId) -> bool {
        self.semantics
            .include_edge_window(edge, view, layer_id, self.window.clone())
    }

    fn include_exploded_edge<G: GraphView>(&self, elid: ELID, t: EventTime, view: G) -> bool {
        self.semantics
            .include_exploded_edge_window(elid, t, view, self.window.clone())
    }

    #[inline]
    fn edge_history<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.semantics
            .edge_history_window(edge, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.semantics
            .edge_history_window_rev(edge, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_exploded_count<'graph, G: GraphView + 'graph>(
        &self,
        edge: EdgeEntryRef,
        view: G,
    ) -> usize {
        self.semantics
            .edge_exploded_count_window(edge, view, self.window.clone())
    }

    #[inline]
    fn edge_exploded<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.semantics
            .edge_window_exploded(e, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_layers<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = LayerId> + Send + Sync + 'graph {
        self.semantics
            .edge_window_layers(e, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        self.semantics
            .edge_earliest_time_window(e, view, self.window.clone())
    }

    #[inline]
    fn edge_exploded_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        self.semantics
            .edge_exploded_earliest_time_window(e, view, t, layer, self.window.clone())
    }

    #[inline]
    fn edge_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        self.semantics
            .edge_latest_time_window(e, view, self.window.clone())
    }

    #[inline]
    fn edge_exploded_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        self.semantics
            .edge_exploded_latest_time_window(e, view, t, layer, self.window.clone())
    }

    #[inline]
    fn edge_deletion_history<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.semantics
            .edge_deletion_history_window(e, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_deletion_history_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        self.semantics
            .edge_deletion_history_window_rev(e, view, layer_ids, self.window)
    }

    #[inline]
    fn edge_is_valid<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        self.semantics
            .edge_is_valid_window(e, view, self.window.clone())
    }

    #[inline]
    fn edge_is_deleted<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        self.semantics
            .edge_is_deleted_window(e, view, self.window.clone())
    }

    #[inline]
    fn edge_is_active<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        self.semantics
            .edge_is_active_window(e, view, self.window.clone())
    }

    #[inline]
    fn edge_is_active_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        self.semantics
            .edge_is_active_exploded_window(e, view, t, layer, self.window.clone())
    }

    #[inline]
    fn edge_is_valid_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        self.semantics
            .edge_is_valid_exploded_window(e, view, t, layer, self.window.clone())
    }

    #[inline]
    fn edge_exploded_deletion<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        self.semantics
            .edge_exploded_deletion_window(e, view, t, layer, self.window.clone())
    }

    #[inline]
    fn temporal_edge_prop_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
        layer_id: LayerId,
    ) -> Option<Prop> {
        self.semantics.temporal_edge_prop_exploded_window(
            e,
            view,
            prop_id,
            t,
            layer_id,
            self.window.clone(),
        )
    }

    #[inline]
    fn temporal_edge_prop_exploded_last_at<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        edge_time: EventTime,
        layer_id: LayerId,
        prop_id: usize,
        at: EventTime,
    ) -> Option<Prop> {
        self.semantics.temporal_edge_prop_exploded_last_at_window(
            e,
            view,
            edge_time,
            layer_id,
            prop_id,
            at,
            self.window.clone(),
        )
    }

    #[inline]
    fn temporal_edge_prop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<Prop> {
        self.semantics
            .temporal_edge_prop_last_at_window(e, view, prop_id, t, self.window.clone())
    }

    #[inline]
    fn temporal_edge_prop_last<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        self.semantics
            .temporal_edge_prop_last_window(e, view, prop_id, self.window.clone())
    }

    #[inline]
    fn temporal_edge_prop_hist<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        self.semantics
            .temporal_edge_prop_hist_window(e, view, layer_ids, prop_id, self.window)
    }

    #[inline]
    fn temporal_edge_prop_hist_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        self.semantics
            .temporal_edge_prop_hist_window_rev(e, view, layer_ids, prop_id, self.window)
    }

    #[inline]
    fn edge_metadata<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        self.semantics
            .edge_metadata_window(e, view, prop_id, self.window.clone())
    }

    fn edge_index_rows(
        &self,
        core: &GraphStorage,
        layers: &LayerIds,
        own: &EdgeList,
    ) -> Option<SegmentedBitset> {
        let candidates =
            self.semantics
                .edge_index_rows_window(core, layers, self.window.clone())?;
        Some(verified_edges(self, core, layers, own, candidates))
    }
}
