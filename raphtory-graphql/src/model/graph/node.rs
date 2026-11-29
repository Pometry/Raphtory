use crate::{
    model::graph::{
        edges::GqlEdges,
        filter_expr_input::GqlFilter,
        history::GqlHistory,
        node_id::GqlNodeId,
        nodes::GqlNodes,
        path_from_node::GqlPathFromNode,
        property::{GqlMetadata, GqlProperties},
        timeindex::{GqlEventTime, GqlTimeInput},
        windowset::GqlNodeWindowSet,
        GqlAlignmentUnit, WindowDuration,
    },
    rayon::blocking_compute,
    GQLError,
};
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields, SimpleObject};
use raphtory::{
    algorithms::components::{
        in_component, in_component_filtered, out_component, out_component_filtered,
    },
    core::utils::time::TryIntoInterval,
    db::{
        api::{
            properties::dyn_props::DynProperties,
            state::ops::DegreeBounds,
            view::{filter_ops::Select, Filter, *},
        },
        graph::node::NodeView,
    },
    prelude::NodeStateOps,
};
use raphtory_api::core::utils::time::IntoTime;

/// Raphtory graph node.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "Node")]
pub struct GqlNode {
    pub(crate) vv: NodeView<'static, DynamicGraph>,
}

impl<G: StaticGraphViewOps + IntoDynamic> From<NodeView<'static, G>> for GqlNode {
    fn from(value: NodeView<'static, G>) -> Self {
        Self {
            vv: NodeView::new_internal(value.graph.into_dynamic(), value.node),
        }
    }
}

/// `threshold` of the `approximate*Degree` fields when none is given.
pub(crate) const DEFAULT_DEGREE_THRESHOLD: usize = 1000;

/// Bounds on the degree of a node, as returned by `approximateDegree`,
/// `approximateInDegree` and `approximateOutDegree`. Equal bounds mean the
/// degree is exact.
#[derive(SimpleObject, Clone)]
#[graphql(name = "DegreeBounds")]
pub struct GqlDegreeBounds {
    /// Lower bound on the degree.
    lower_bound: usize,
    /// Upper bound on the degree.
    upper_bound: usize,
}

impl From<DegreeBounds> for GqlDegreeBounds {
    fn from(bounds: DegreeBounds) -> Self {
        Self {
            lower_bound: bounds.lower,
            upper_bound: bounds.upper,
        }
    }
}

#[ResolvedObjectFields]
/// A collection of edges.
///
/// Collections can be filtered and used to create lists.
impl GqlNode {
    /// Returns the unique id of the node — `String` for string-indexed
    /// graphs, non-negative `Int` for integer-indexed graphs.
    pub async fn id(&self) -> GqlNodeId {
        GqlNodeId(self.vv.id())
    }

    /// Returns the name of the node.
    pub async fn name(&self) -> String {
        self.vv.name()
    }

    ////////////////////////
    // LAYERS AND WINDOWS //
    ////////////////////////

    /// Return a view of the node containing only the default layer.
    pub async fn default_layer(&self) -> GqlNode {
        self.vv.default_layer().into()
    }

    /// Return a view of node containing all layers specified.
    pub async fn layers(
        &self,
        #[graphql(desc = "Layer names to include.")] names: Vec<String>,
    ) -> Result<GqlNode, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.valid_layers(names).into()).await?)
    }

    /// Returns a collection containing nodes belonging to all layers except the excluded list of layers.
    pub async fn exclude_layers(
        &self,
        #[graphql(desc = "Layer names to exclude.")] names: Vec<String>,
    ) -> Result<GqlNode, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.exclude_valid_layers(names).into()).await?)
    }

    /// Returns a collection containing nodes belonging to the specified layer.
    pub async fn layer(&self, #[graphql(desc = "Layer name to include.")] name: String) -> GqlNode {
        self.vv.valid_layers(name).into()
    }

    /// Returns a collection containing nodes belonging to all layers except the excluded layer.
    pub async fn exclude_layer(
        &self,
        #[graphql(desc = "Layer name to exclude.")] name: String,
    ) -> GqlNode {
        self.vv.exclude_valid_layers(name).into()
    }

    /// Creates a WindowSet with the specified window size and optional step using a rolling window.
    ///
    /// A rolling window is a window that moves forward by step size at each iteration.
    ///
    /// `alignmentUnit` optionally aligns the windows to the specified unit. `UNALIGNED` can be passed for no alignment.
    /// If unspecified (i.e. by default), alignment is done on the smallest unit of time in the step (or window if no step is passed).
    /// e.g. "1 month and 1 day" will align at the start of the day.
    /// Note that passing a step larger than window while `alignmentUnit` is not `UNALIGNED` may lead to some entries appearing before
    /// the start of the first window and/or after the end of the last window (i.e. not included in any window).
    pub async fn rolling(
        &self,
        #[graphql(
            desc = "Width of each window. Pass either `{epoch: <ms>}` for a discrete number of milliseconds (e.g. `{epoch: 1000}` for 1 second), or `{duration: <text>}` for a calendar duration (e.g. `{duration: 1 day}` or `{duration: 2 hours and 30 minutes}`)."
        )]
        window: WindowDuration,
        #[graphql(
            desc = "Optional gap between the start of one window and the start of the next. Accepts the same `{epoch: <ms>}` or `{duration: <text>}` values as `window`. Defaults to `window` — i.e. windows touch end-to-end with no overlap and no gap."
        )]
        step: Option<WindowDuration>,
        #[graphql(
            desc = "Optional anchor for window boundaries — pass `UNALIGNED` to disable, or one of the unit values (e.g. `DAY`, `HOUR`, `MINUTE`) to align edges to that calendar unit. Defaults to the smallest unit present in `step` (or `window` if no step is set)."
        )]
        alignment_unit: Option<GqlAlignmentUnit>,
    ) -> Result<GqlNodeWindowSet, GQLError> {
        let window = window.try_into_interval()?;
        let step = step.map(|x| x.try_into_interval()).transpose()?;
        let ws = if let Some(unit) = alignment_unit {
            self.vv.rolling_aligned(window, step, unit.into())?
        } else {
            self.vv.rolling(window, step)?
        };
        Ok(GqlNodeWindowSet::new(ws))
    }

    /// Creates a WindowSet with the specified step size using an expanding window.
    ///
    /// An expanding window is a window that grows by step size at each iteration.
    ///
    /// `alignmentUnit` optionally aligns the windows to the specified unit. `UNALIGNED` can be passed for no alignment.
    /// If unspecified (i.e. by default), alignment is done on the smallest unit of time in the step.
    /// e.g. "1 month and 1 day" will align at the start of the day.
    pub async fn expanding(
        &self,
        #[graphql(
            desc = "How much the window grows by on each step. Pass either `{epoch: <ms>}` for a discrete number of milliseconds, or `{duration: <text>}` for a calendar duration (e.g. `{duration: 1 day}`)."
        )]
        step: WindowDuration,
        #[graphql(
            desc = "Optional anchor for window boundaries — pass `UNALIGNED` to disable, or one of the unit values (e.g. `DAY`, `HOUR`, `MINUTE`) to align edges to that calendar unit. Defaults to the smallest unit present in `step`."
        )]
        alignment_unit: Option<GqlAlignmentUnit>,
    ) -> Result<GqlNodeWindowSet, GQLError> {
        let step = step.try_into_interval()?;
        let ws = if let Some(unit) = alignment_unit {
            self.vv.expanding_aligned(step, unit.into())?
        } else {
            self.vv.expanding(step)?
        };
        Ok(GqlNodeWindowSet::new(ws))
    }

    /// Create a view of the node including all events between the specified start (inclusive) and end (exclusive).
    pub async fn window(
        &self,
        #[graphql(desc = "Inclusive lower bound.")] start: GqlTimeInput,
        #[graphql(desc = "Exclusive upper bound.")] end: GqlTimeInput,
    ) -> GqlNode {
        self.vv.window(start.into_time(), end.into_time()).into()
    }

    /// Create a view of the node including all events at a specified time.
    pub async fn at(
        &self,
        #[graphql(desc = "Instant to pin the view to.")] time: GqlTimeInput,
    ) -> GqlNode {
        self.vv.at(time.into_time()).into()
    }

    /// Create a view of the node including all events at the latest time.
    pub async fn latest(&self) -> Result<GqlNode, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.latest().into()).await?)
    }

    /// Create a view of the node including all events that are valid at the specified time.
    pub async fn snapshot_at(
        &self,
        #[graphql(desc = "Instant at which entities must be valid.")] time: GqlTimeInput,
    ) -> GqlNode {
        self.vv.snapshot_at(time.into_time()).into()
    }

    /// Create a view of the node including all events that are valid at the latest time.
    pub async fn snapshot_latest(&self) -> Result<GqlNode, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.snapshot_latest().into()).await?)
    }

    /// Create a view of the node including all events before specified end time (exclusive).
    pub async fn before(
        &self,
        #[graphql(desc = "Exclusive upper bound.")] time: GqlTimeInput,
    ) -> GqlNode {
        self.vv.before(time.into_time()).into()
    }

    /// Create a view of the node including all events after the specified start time (exclusive).
    pub async fn after(
        &self,
        #[graphql(desc = "Exclusive lower bound.")] time: GqlTimeInput,
    ) -> GqlNode {
        self.vv.after(time.into_time()).into()
    }

    /// Set the start of the window to the larger of a specified start time and self.start().
    pub async fn shrink_start(
        &self,
        #[graphql(desc = "Proposed new start (TimeInput); ignored if it would widen the window.")]
        start: GqlTimeInput,
    ) -> Self {
        self.vv.shrink_start(start.into_time()).into()
    }

    /// Set the end of the window to the smaller of a specified end and self.end().
    pub async fn shrink_end(
        &self,
        #[graphql(desc = "Proposed new end (TimeInput); ignored if it would widen the window.")]
        end: GqlTimeInput,
    ) -> Self {
        self.vv.shrink_end(end.into_time()).into()
    }

    ////////////////////////
    //// TIME QUERIES //////
    ////////////////////////

    /// Returns the earliest time that the node exists.
    pub async fn earliest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.earliest_time().into()).await?)
    }

    /// Returns the time of the first update made to the node.
    pub async fn first_update(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.history().earliest_time().into()).await?)
    }

    /// Returns the latest time that the node exists.
    pub async fn latest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.latest_time().into()).await?)
    }

    /// Returns the time of the last update made to the node.
    pub async fn last_update(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.history().latest_time().into()).await?)
    }

    /// Gets the start time for the window. The timestamp is null if there is no window.
    pub async fn start(&self) -> GqlEventTime {
        self.vv.start().into()
    }

    /// Gets the end time for the window. The timestamp is null if there is no window.
    pub async fn end(&self) -> GqlEventTime {
        self.vv.end().into()
    }

    /// Returns a history object for the node, with time entries for node additions and changes made to node.
    pub async fn history(&self) -> Result<GqlHistory, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.history().into()).await?)
    }

    /// Get the number of edge events for this node.
    pub async fn edge_history_count(&self) -> usize {
        self.vv.edge_history_count()
    }

    /// Check if the node is active and its history is not empty.
    pub async fn is_active(&self) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.is_active()).await?)
    }

    /// Returns the size of the window covered by this view (`end - start`), or null if the view is unbounded.
    pub async fn window_size(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.window_size().map(|s| s as i64)).await?)
    }

    /// Check if a layer with the given name is present in this view.
    pub async fn has_layer(
        &self,
        #[graphql(desc = "Layer name to look for.")] name: String,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.has_layer(name)).await?)
    }

    ////////////////////////
    /////// PROPERTIES /////
    ////////////////////////

    /// Returns the type of node.
    pub async fn node_type(&self) -> Option<String> {
        match self.vv.node_type() {
            None => None,
            str => str.map(|s| (*s).to_string()),
        }
    }

    /// Returns the properties of the node.
    pub async fn properties(&self) -> GqlProperties {
        Into::<DynProperties>::into(self.vv.properties()).into()
    }

    /// Returns the metadata of the node.
    pub async fn metadata(&self) -> GqlMetadata {
        self.vv.metadata().into()
    }

    ////////////////////////
    //// EDGE GETTERS //////
    ////////////////////////

    /// Returns the number of unique counter parties for this node.
    pub async fn degree(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.degree()).await?)
    }

    /// Returns the number of edges with this node as the source.
    pub async fn out_degree(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.out_degree()).await?)
    }

    /// Returns the number of edges with this node as the destination.
    pub async fn in_degree(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.vv.in_degree()).await?)
    }

    /// Returns bounds on the number of unique counter parties for this node, counting them
    /// exactly only when that walks at most `threshold` adjacency entries. Otherwise the bounds
    /// are read from the node's adjacency sizes, ignoring any window or filter, so in a windowed
    /// or filtered view the lower bound drops to 0.
    pub async fn approximate_degree(
        &self,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<GqlDegreeBounds, GQLError> {
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || self_clone.vv.degree_bounds(threshold).into()).await?)
    }

    /// Returns bounds on the number of edges with this node as the source, counting them exactly
    /// only when that is cheap; see `approximateDegree`.
    pub async fn approximate_out_degree(
        &self,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<GqlDegreeBounds, GQLError> {
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || self_clone.vv.out_degree_bounds(threshold).into()).await?)
    }

    /// Returns bounds on the number of edges with this node as the destination, counting them
    /// exactly only when that is cheap; see `approximateDegree`.
    pub async fn approximate_in_degree(
        &self,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<GqlDegreeBounds, GQLError> {
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || self_clone.vv.in_degree_bounds(threshold).into()).await?)
    }

    /// Nodes that can reach this one via out-edges. `select` is a filter expression — node and edge
    /// predicates, views, and their `and`/`or`/`not` combinations — scoping which nodes/edges the walk
    /// steps through. The returned nodes are on the full graph so their other-layer neighbours stay
    /// queryable.
    pub async fn in_component(
        &self,
        #[graphql(
            desc = "Filter expression scoping which nodes and edges the walk steps through; a node it excludes is neither returned nor walked through."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNodes, GQLError> {
        let self_clone = self.clone();
        match select {
            Some(select) => Ok(blocking_compute(move || {
                in_component_filtered(self_clone.vv.clone(), select)
                    .map(|state| GqlNodes::new(state.nodes()))
            })
            .await??),
            None => Ok(blocking_compute(move || {
                GqlNodes::new(in_component(self_clone.vv.clone()).nodes())
            })
            .await?),
        }
    }

    /// Nodes reachable from this one via out-edges. `select` is a filter expression — node and edge
    /// predicates, views, and their `and`/`or`/`not` combinations — scoping which nodes/edges the walk
    /// steps through. The returned nodes are on the full (unfiltered) graph, so their other-layer
    /// neighbours remain queryable.
    pub async fn out_component(
        &self,
        #[graphql(
            desc = "Filter expression scoping which nodes and edges the walk steps through; a node it excludes is neither returned nor walked through."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNodes, GQLError> {
        let self_clone = self.clone();
        match select {
            Some(select) => Ok(blocking_compute(move || {
                out_component_filtered(self_clone.vv.clone(), select)
                    .map(|state| GqlNodes::new(state.nodes()))
            })
            .await??),
            None => Ok(blocking_compute(move || {
                GqlNodes::new(out_component(self_clone.vv.clone()).nodes())
            })
            .await?),
        }
    }

    /// Returns all connected edges.
    pub async fn edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlEdges, GQLError> {
        let base = self.vv.edges();
        if let Some(sel) = select {
            let narrowed = blocking_compute(move || base.select(sel)).await??;
            return Ok(GqlEdges::new(narrowed));
        }
        Ok(GqlEdges::new(base))
    }

    /// Returns outgoing edges.
    pub async fn out_edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlEdges, GQLError> {
        let base = self.vv.out_edges();
        if let Some(sel) = select {
            let narrowed = blocking_compute(move || base.select(sel)).await??;
            return Ok(GqlEdges::new(narrowed));
        }
        Ok(GqlEdges::new(base))
    }

    /// Returns incoming edges.
    pub async fn in_edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlEdges, GQLError> {
        let base = self.vv.in_edges();
        if let Some(sel) = select {
            let narrowed = blocking_compute(move || base.select(sel)).await??;
            return Ok(GqlEdges::new(narrowed));
        }
        Ok(GqlEdges::new(base))
    }

    /// Returns neighbouring nodes.
    pub async fn neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.vv.neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Returns the number of neighbours that have at least one in-going edge to this node.
    pub async fn in_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.vv.in_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Returns the number of neighbours that have at least one out-going edge from this node.
    pub async fn out_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.vv.out_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Return this node with `expr` applied to everything reached through it:
    /// its neighbours, edges, degrees and properties all see the filtered graph,
    /// and so does every later traversal.
    pub async fn filter(
        &self,
        #[graphql(
            desc = "Filter expression: node/edge predicates, graph views, or and/or/not combinations (and = intersection)."
        )]
        expr: GqlFilter,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        blocking_compute(move || {
            let filtered = self_clone.vv.filter(expr)?;
            Ok(self_clone.update(filtered.into_dynamic()))
        })
        .await?
    }
}

impl GqlNode {
    fn update<N: Into<NodeView<'static, DynamicGraph>>>(&self, node: N) -> Self {
        Self { vv: node.into() }
    }
}
