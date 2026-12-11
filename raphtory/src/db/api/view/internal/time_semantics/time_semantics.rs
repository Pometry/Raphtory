use crate::db::api::view::internal::{
    time_semantics::{
        base_time_semantics::BaseTimeSemantics, event_semantics::EventSemantics,
        multi_window_time_semantics::MultiWindowTimeSemantics,
        persistent_semantics::PersistentSemantics, time_ranges::TimeRanges,
        time_semantics_ops::NodeTimeSemanticsOps, window_time_semantics::WindowTimeSemantics,
    },
    EdgeTimeSemanticsOps, GraphView,
};
use iter_enum::{DoubleEndedIterator, ExactSizeIterator, FusedIterator, Iterator};
use raphtory_api::core::{
    entities::{properties::prop::Prop, LayerId, LayerIds, ELID},
    storage::timeindex::EventTime,
};
use raphtory_storage::graph::{graph::GraphStorage, nodes::node_ref::NodeStorageRef};
use std::ops::Range;
use storage::{
    api::time_index::{TimeWindow, WindowBitmaps},
    EdgeEntryRef,
};

/// Which ids a time index answer holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexIds {
    Nodes,
    Edges,
}

#[derive(Clone, Debug)]
pub enum TimeSemantics {
    Base(BaseTimeSemantics),
    Window(WindowTimeSemantics),
    MultiWindow(MultiWindowTimeSemantics),
}

macro_rules! for_all {
    ($value:expr, $pattern:pat => $result:expr) => {
        match $value {
            TimeSemantics::Base($pattern) => $result,
            TimeSemantics::Window($pattern) => $result,
            TimeSemantics::MultiWindow($pattern) => $result,
        }
    };
}

#[derive(Iterator, DoubleEndedIterator, ExactSizeIterator, FusedIterator)]
pub enum TimeSemanticsVariants<Base, Window, MultiWindow> {
    Base(Base),
    Window(Window),
    MultiWindow(MultiWindow),
}

macro_rules! for_all_iter {
    ($value:expr, $pattern:pat => $result:expr) => {
        match $value {
            TimeSemantics::Base($pattern) => TimeSemanticsVariants::Base($result),
            TimeSemantics::Window($pattern) => TimeSemanticsVariants::Window($result),
            TimeSemantics::MultiWindow($pattern) => TimeSemanticsVariants::MultiWindow($result),
        }
    };
}

impl NodeTimeSemanticsOps for TimeSemantics {
    fn node_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.node_earliest_time(node, view))
    }

    fn node_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.node_latest_time(node, view))
    }

    fn node_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_history(node, view, layer_ids))
    }

    fn node_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = EventTime> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_history_rev(node, view, layer_ids))
    }

    fn node_updates<'graph>(
        self,
        node: NodeStorageRef<'graph>,
        layer_ids: &'graph LayerIds,
        prop_ids: &'graph [usize],
    ) -> impl Iterator<Item = (EventTime, LayerId, Vec<(usize, Prop)>)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_updates(node, layer_ids, prop_ids))
    }

    fn node_valid<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> bool {
        for_all!(self, semantics => semantics.node_valid(node, view))
    }

    fn node_tprop_iter<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_tprop_iter(node, view, prop_id))
    }

    fn node_tprop_iter_rev<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, Prop)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_tprop_iter_rev(node, view, prop_id))
    }

    fn node_tprop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<(EventTime, Prop)> {
        for_all!(self, semantics => semantics.node_tprop_last_at(node, view, prop_id, t))
    }

    fn node_edge_history_count<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
    ) -> usize {
        for_all!(self, semantics => semantics.node_edge_history_count(node, view))
    }

    fn node_edge_history<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_edge_history(node, view, layer_ids))
    }

    fn node_edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        node: NodeStorageRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, ELID)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.node_edge_history_rev(node, view, layer_ids))
    }

    fn node_tprop_last<'graph, G: GraphView + 'graph>(
        &self,
        node: NodeStorageRef<'graph>,
        view: &'graph G,
        prop_id: usize,
    ) -> Option<(EventTime, Prop)> {
        for_all!(self, semantics => semantics.node_tprop_last(node, view, prop_id))
    }
}

impl EdgeTimeSemanticsOps for TimeSemantics {
    fn handle_edge_update_filter<G: GraphView>(
        &self,
        t: EventTime,
        eid: ELID,
        view: G,
    ) -> Option<(EventTime, ELID)> {
        for_all!(self, semantics => semantics.handle_edge_update_filter(t, eid, view))
    }

    fn include_edge<G: GraphView>(&self, edge: EdgeEntryRef, view: G, layer_id: LayerId) -> bool {
        for_all!(self, semantics => semantics.include_edge(edge, view, layer_id))
    }

    fn include_exploded_edge<G: GraphView>(&self, elid: ELID, t: EventTime, view: G) -> bool {
        for_all!(self, semantics => semantics.include_exploded_edge(elid, t, view))
    }

    fn edge_history<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_history(edge, view, layer_ids))
    }

    fn edge_history_rev<'graph, G: GraphView + 'graph>(
        self,
        edge: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_history_rev(edge, view, layer_ids))
    }

    fn edge_exploded_count<'graph, G: GraphView + 'graph>(
        &self,
        edge: EdgeEntryRef,
        view: G,
    ) -> usize {
        for_all!(self, semantics => semantics.edge_exploded_count(edge, view))
    }

    fn edge_exploded<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_exploded(e, view, layer_ids))
    }

    fn edge_layers<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = LayerId> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_layers(e, view, layer_ids))
    }

    fn edge_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.edge_earliest_time(e, view))
    }

    fn edge_exploded_earliest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.edge_exploded_earliest_time(e, view, t, layer))
    }

    fn edge_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.edge_latest_time(e, view))
    }

    fn edge_exploded_latest_time<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.edge_exploded_latest_time(e, view, t, layer))
    }

    fn edge_deletion_history<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_deletion_history(e, view, layer_ids))
    }

    fn edge_deletion_history_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
    ) -> impl Iterator<Item = (EventTime, LayerId)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.edge_deletion_history_rev(e, view, layer_ids))
    }

    fn edge_is_valid<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        for_all!(self, semantics => semantics.edge_is_valid(e, view))
    }

    fn edge_is_deleted<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        for_all!(self, semantics => semantics.edge_is_deleted(e, view))
    }

    fn edge_is_active<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
    ) -> bool {
        for_all!(self, semantics => semantics.edge_is_active(e, view))
    }

    fn edge_is_active_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        for_all!(self, semantics => semantics.edge_is_active_exploded(e, view, t, layer))
    }

    fn edge_is_valid_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> bool {
        for_all!(self, semantics => semantics.edge_is_valid_exploded(e, view, t, layer))
    }

    fn edge_exploded_deletion<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        t: EventTime,
        layer: LayerId,
    ) -> Option<EventTime> {
        for_all!(self, semantics => semantics.edge_exploded_deletion(e, view, t, layer))
    }

    fn temporal_edge_prop_exploded<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
        layer_id: LayerId,
    ) -> Option<Prop> {
        for_all!(self, semantics => semantics.temporal_edge_prop_exploded(e, view, prop_id, t, layer_id))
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
        for_all!(self, semantics => semantics.temporal_edge_prop_exploded_last_at(e, view, edge_time, layer_id, prop_id, at))
    }

    fn temporal_edge_prop_last_at<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
        t: EventTime,
    ) -> Option<Prop> {
        for_all!(self, semantics => semantics.temporal_edge_prop_last_at(e, view, prop_id, t))
    }

    fn temporal_edge_prop_last<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        for_all!(self, semantics => semantics.temporal_edge_prop_last(e, view, prop_id))
    }

    fn temporal_edge_prop_hist<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.temporal_edge_prop_hist(e, view, layer_ids, prop_id))
    }

    fn temporal_edge_prop_hist_rev<'graph, G: GraphView + 'graph>(
        self,
        e: EdgeEntryRef<'graph>,
        view: G,
        layer_ids: &'graph LayerIds,
        prop_id: usize,
    ) -> impl Iterator<Item = (EventTime, LayerId, Prop)> + Send + Sync + 'graph {
        for_all_iter!(self, semantics => semantics.temporal_edge_prop_hist_rev(e, view, layer_ids, prop_id))
    }

    /// Get edge metadata
    ///
    /// Returns:
    ///     PropValue:
    fn edge_metadata<'graph, G: GraphView + 'graph>(
        &self,
        e: EdgeEntryRef<'graph>,
        view: G,
        prop_id: usize,
    ) -> Option<Prop> {
        for_all!(self, semantics => semantics.edge_metadata(e, view, prop_id))
    }
}

impl TimeSemantics {
    pub fn persistent() -> Self {
        TimeSemantics::Base(BaseTimeSemantics::Persistent(PersistentSemantics))
    }

    pub fn event() -> Self {
        TimeSemantics::Base(BaseTimeSemantics::Event(EventSemantics))
    }

    /// Edges last from an addition to the next deletion.
    pub fn is_persistent(&self) -> bool {
        matches!(self.base(), BaseTimeSemantics::Persistent(_))
    }

    /// The underlying semantics, whatever the current restriction.
    pub fn base(&self) -> BaseTimeSemantics {
        match self {
            TimeSemantics::Base(semantics) => *semantics,
            TimeSemantics::Window(window) => window.semantics,
            TimeSemantics::MultiWindow(multi) => multi.semantics,
        }
    }

    /// Semantics bounded to `ranges`, which must already be resolved against
    /// whatever the caller is restricted to — a view intersects once when it is
    /// built, and then builds its semantics from the result on every call
    /// without redoing that work.
    ///
    /// The number of ranges selects the variant: none is the empty window
    /// (`start..start`, as `WindowTimeSemantics::window` already produces), one
    /// is `Window`, more is `MultiWindow`.
    pub fn from_ranges(semantics: BaseTimeSemantics, ranges: TimeRanges) -> Self {
        match ranges.first() {
            None => TimeSemantics::Window(WindowTimeSemantics {
                semantics,
                window: EventTime::MIN..EventTime::MIN,
            }),
            Some(window) if ranges.len() == 1 => {
                TimeSemantics::Window(WindowTimeSemantics { semantics, window })
            }
            Some(_) => TimeSemantics::MultiWindow(MultiWindowTimeSemantics {
                semantics,
                windows: ranges,
            }),
        }
    }

    /// The nodes or edges over `layers` in the time this restriction keeps, from `core`'s time
    /// index: one window's answer, or the union of each range's. `None` when it keeps all
    /// time, or when the index does not answer; the caller scans.
    pub fn index_rows(
        &self,
        core: &GraphStorage,
        layers: &LayerIds,
        ids: IndexIds,
    ) -> Option<WindowBitmaps> {
        let windows: Vec<Range<EventTime>> = match self {
            TimeSemantics::Base(_) => return None,
            TimeSemantics::Window(window) => vec![window.window.clone()],
            TimeSemantics::MultiWindow(multi) => multi.windows.iter().collect(),
        };
        if !core.time_index_answers(layers) {
            return None;
        }
        let persistent = self.is_persistent();
        let stride = match ids {
            IndexIds::Nodes => core.node_stride(),
            IndexIds::Edges => core.edge_stride(),
        };
        let mut rows = WindowBitmaps::empty(stride);
        // an empty range keeps nothing
        for range in windows.into_iter().filter(|range| range.start < range.end) {
            let window = TimeWindow {
                persistent,
                start: range.start,
                end: range.end,
            };
            let answer = match ids {
                IndexIds::Nodes => core.window_nodes(&window, layers)?,
                IndexIds::Edges => core.window_edges(&window, layers)?,
            };
            rows = rows.union(&answer);
        }
        Some(rows)
    }

    /// Restrict to one window, intersected with any restriction already
    /// present. Nothing is allocated on the way from `Base` or `Window`, which
    /// is every call a `WindowedGraph` makes.
    pub fn window(self, w: Range<EventTime>) -> Self {
        match self {
            TimeSemantics::Base(semantics) => TimeSemantics::Window(WindowTimeSemantics {
                semantics,
                window: w,
            }),
            TimeSemantics::Window(window) => TimeSemantics::Window(window.window(w)),
            // TODO(#2776): a window over a multi-window view clips here on every
            // call; a view that carries its resolved semantics clips once.
            TimeSemantics::MultiWindow(multi) => {
                Self::from_ranges(multi.semantics, multi.windows.clipped_to(&w))
            }
        }
    }
}
