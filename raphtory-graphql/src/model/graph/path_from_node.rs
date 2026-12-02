use crate::{
    model::graph::{
        collection::{check_list_allowed, check_page_limit},
        edges::GqlEdges,
        filter_expr_input::GqlFilter,
        history::GqlHistory,
        node::{GqlDegreeBounds, GqlNode, DEFAULT_DEGREE_THRESHOLD},
        timeindex::{GqlEventTime, GqlTimeInput},
        windowset::GqlPathFromNodeWindowSet,
        GqlAlignmentUnit, WindowDuration,
    },
    rayon::blocking_compute,
    GQLError,
};
use async_graphql::Context;
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields};
use raphtory::{
    core::utils::time::TryIntoInterval,
    db::{
        api::view::{filter_ops::Select, DynamicGraph, Filter},
        graph::path::PathFromNode,
    },
    prelude::*,
};
use raphtory_api::core::utils::time::IntoTime;

/// A collection of nodes anchored to a source node — the result of traversals
/// like `node.neighbours`, `inNeighbours`, or `outNeighbours`. Supports all
/// the usual view transforms (window, layer, filter, ...) and can be chained
/// to walk further hops.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "PathFromNode")]
pub struct GqlPathFromNode {
    pub(crate) nn: PathFromNode<'static, DynamicGraph>,
}

impl GqlPathFromNode {
    fn update<N: Into<PathFromNode<'static, DynamicGraph>>>(&self, nodes: N) -> Self {
        GqlPathFromNode::new(nodes)
    }
}

impl GqlPathFromNode {
    pub(crate) fn new<N: Into<PathFromNode<'static, DynamicGraph>>>(nodes: N) -> Self {
        Self { nn: nodes.into() }
    }

    fn iter(&self) -> Box<dyn Iterator<Item = GqlNode> + '_> {
        let iter = self.nn.iter().map(GqlNode::from);
        Box::new(iter)
    }
}

#[ResolvedObjectFields]
impl GqlPathFromNode {
    ////////////////////////
    // LAYERS AND WINDOWS //
    ////////////////////////

    /// Returns a view of PathFromNode containing the specified layers; layer names that do not exist are ignored.
    pub async fn layers(
        &self,
        #[graphql(desc = "Layer names to include.")] names: Vec<String>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.valid_layers(names))).await?)
    }

    /// Return a view of PathFromNode restricted to the default layer.
    pub async fn default_layer(&self) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.default_layer())).await?)
    }

    /// Return a view of PathFromNode containing all layers except the specified excluded layers; layer names that do not exist are ignored.
    pub async fn exclude_layers(
        &self,
        #[graphql(desc = "Layer names to exclude.")] names: Vec<String>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.update(self_clone.nn.exclude_valid_layers(names)))
                .await?,
        )
    }

    /// Return a view of PathFromNode containing the specified layer; a layer name that does not exist is ignored.
    pub async fn layer(&self, #[graphql(desc = "Layer name to include.")] name: String) -> Self {
        self.update(self.nn.valid_layers(name))
    }

    /// Return a view of PathFromNode containing all layers except the specified excluded layer; a layer name that does not exist is ignored.
    pub async fn exclude_layer(
        &self,
        #[graphql(desc = "Layer name to exclude.")] name: String,
    ) -> Self {
        self.update(self.nn.exclude_valid_layers(name))
    }

    /// Creates a WindowSet with the given window size and optional step using a rolling window.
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
    ) -> Result<GqlPathFromNodeWindowSet, GQLError> {
        let window = window.try_into_interval()?;
        let step = step.map(|x| x.try_into_interval()).transpose()?;
        let ws = if let Some(unit) = alignment_unit {
            self.nn.rolling_aligned(window, step, unit.into())?
        } else {
            self.nn.rolling(window, step)?
        };
        Ok(GqlPathFromNodeWindowSet::new(ws))
    }

    /// Creates a WindowSet with the given step size using an expanding window.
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
    ) -> Result<GqlPathFromNodeWindowSet, GQLError> {
        let step = step.try_into_interval()?;
        let ws = if let Some(unit) = alignment_unit {
            self.nn.expanding_aligned(step, unit.into())?
        } else {
            self.nn.expanding(step)?
        };
        Ok(GqlPathFromNodeWindowSet::new(ws))
    }

    /// Create a view of the PathFromNode including all events between a specified start (inclusive) and end (exclusive).
    pub async fn window(
        &self,
        #[graphql(desc = "Inclusive lower bound.")] start: GqlTimeInput,
        #[graphql(desc = "Exclusive upper bound.")] end: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.window(start.into_time(), end.into_time()))
    }

    /// Create a view of the PathFromNode including all events at time.
    pub async fn at(
        &self,
        #[graphql(desc = "Instant to pin the view to.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.at(time.into_time()))
    }

    /// Create a view of the PathFromNode including all events that are valid at the latest time.
    pub async fn snapshot_latest(&self) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.snapshot_latest())).await?)
    }

    /// Create a view of the PathFromNode including all events that are valid at the specified time.
    pub async fn snapshot_at(
        &self,
        #[graphql(desc = "Instant at which entities must be valid.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.snapshot_at(time.into_time()))
    }

    /// Create a view of the PathFromNode including all events at the latest time.
    pub async fn latest(&self) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.latest())).await?)
    }

    /// Create a view of the PathFromNode including all events before the specified end (exclusive).
    pub async fn before(
        &self,
        #[graphql(desc = "Exclusive upper bound.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.before(time.into_time()))
    }

    /// Create a view of the PathFromNode including all events after the specified start (exclusive).
    pub async fn after(
        &self,
        #[graphql(desc = "Exclusive lower bound.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.after(time.into_time()))
    }

    /// Set the start of the window to the larger of the specified start and self.start().
    pub async fn shrink_start(
        &self,
        #[graphql(desc = "Proposed new start (TimeInput); ignored if it would widen the window.")]
        start: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.shrink_start(start.into_time()))
    }

    /// Set the end of the window to the smaller of the specified end and self.end().
    pub async fn shrink_end(
        &self,
        #[graphql(desc = "Proposed new end (TimeInput); ignored if it would widen the window.")]
        end: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.shrink_end(end.into_time()))
    }

    /// Narrow this path to neighbours whose node type is in the given set.
    pub async fn type_filter(
        &self,
        #[graphql(desc = "Node types to keep.")] node_types: Vec<String>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.update(self_clone.nn.type_filter(&node_types)))
                .await?,
        )
    }

    ////////////////////////
    //// TIME QUERIES //////
    ////////////////////////

    /// Returns the earliest time that this PathFromNode is valid or null if the PathFromNode is valid for all times.
    pub async fn start(&self) -> GqlEventTime {
        self.nn.start().into()
    }

    /// Returns the latest time that this PathFromNode is valid or null if the PathFromNode is valid for all times.
    pub async fn end(&self) -> GqlEventTime {
        self.nn.end().into()
    }

    /// Returns the size of the window covered by this view (`end - start`), or null if the view is unbounded.
    pub async fn window_size(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.window_size().map(|s| s as i64)).await?)
    }

    /// Check if a layer with the given name is present in this view.
    pub async fn has_layer(
        &self,
        #[graphql(desc = "Layer name to look for.")] name: String,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.has_layer(name)).await?)
    }

    /// Returns a single history object combining the time entries of all nodes reachable from the source in this view.
    pub async fn combined_history(&self) -> Result<GqlHistory, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.combined_history().into()).await?)
    }

    ///////////////////
    //// METRICS //////
    ///////////////////

    /// The degree (number of incident edges) of every node in the path, in order.
    pub async fn degree(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.degree().collect()).await?)
    }

    /// The in-degree (number of incoming edges) of every node in the path, in order.
    pub async fn in_degree(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.in_degree().collect()).await?)
    }

    /// The out-degree (number of outgoing edges) of every node in the path, in order.
    pub async fn out_degree(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.out_degree().collect()).await?)
    }

    /// Bounds on the degree of every node in the path, in order; see `Node.approximateDegree`.
    pub async fn approximate_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .degree_bounds(threshold)
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// Bounds on the in-degree of every node in the path, in order; see `Node.approximateInDegree`.
    pub async fn approximate_in_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .in_degree_bounds(threshold)
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// Bounds on the out-degree of every node in the path, in order; see `Node.approximateOutDegree`.
    pub async fn approximate_out_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .out_degree_bounds(threshold)
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// The number of edge updates incident to every node in the path, in order.
    pub async fn edge_history_count(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.edge_history_count().collect()).await?)
    }

    /////////////////
    //// List ///////
    /////////////////

    /// The property keys this collection reports: the first member's registry
    /// view — the graph's registered property keys for the entity kind — or an
    /// empty list when there are no members. Mirrors the local collection
    /// `properties.keys()`.
    pub async fn property_keys(&self) -> Result<Vec<String>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            {
                let mut it = self_clone.nn.properties();
                it
            }
            .next()
            .map(|p| p.keys().map(|k| k.to_string()).collect())
            .unwrap_or_default()
        })
        .await?)
    }

    /// The metadata keys this collection reports: the first member's registry
    /// view, or an empty list when there are no members. Mirrors the local
    /// collection `metadata.keys()`.
    pub async fn metadata_keys(&self) -> Result<Vec<String>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            {
                let mut it = self_clone.nn.metadata();
                it
            }
            .next()
            .map(|p| p.keys().map(|k| k.to_string()).collect())
            .unwrap_or_default()
        })
        .await?)
    }

    /// Number of neighbour nodes reachable from the source in this view.
    pub async fn count(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.len()).await?)
    }

    /// Fetch one page with a number of items up to a specified limit, optionally offset by a specified amount.
    /// `pageIndex` sets the number of pages to skip (defaults to 0).
    ///
    /// For example, if `page(limit: 5, pageIndex: 2, offset: 1)` is called, a page with 5 items, offset by 11 items (2 pages of 5 + 1),
    /// will be returned.
    pub async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> async_graphql::Result<Vec<GqlNode>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone.iter().skip(start).take(limit).collect()
        })
        .await?)
    }

    /// Materialise every neighbour node in the path. Rejected by the server when
    /// bulk list endpoints are disabled; use `page` for paginated access instead.
    pub async fn list(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<GqlNode>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.iter().collect()).await?)
    }

    /// Every neighbour node's id (name) as a flat list of strings. Rejected by the
    /// server when bulk list endpoints are disabled.
    pub async fn ids(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<String>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.name().collect()).await?)
    }

    /// Narrow the neighbour set to nodes matching `expr`. The filter sticks to
    /// the returned path — every subsequent traversal (further hops, edges,
    /// properties) continues to see the filtered scope.
    ///
    /// Useful when you want one scoping rule to apply across the whole query.
    /// E.g. restricting the whole traversal to a specific week:
    ///
    /// ```text
    /// node(name: "A") { neighbours { filter(expr: {view: [{window: {...week...}}]}) {
    ///   list { neighbours { list { name } } }   # further hops still windowed
    /// } } }
    /// ```
    ///
    /// Contrast with `select`, which applies here and is not carried through.
    pub async fn filter(
        &self,
        #[graphql(
            desc = "Filter expression: node/edge predicates, graph views, or and/or/not combinations (and = intersection)."
        )]
        expr: GqlFilter,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        blocking_compute(move || {
            let filtered = self_clone.nn.filter(expr)?;
            Ok(self_clone.update(filtered.into_dyn()))
        })
        .await?
    }

    /// Narrow the neighbour set to nodes matching `expr`, but only at this hop
    /// — further traversals out of these nodes see the unfiltered graph again.
    ///
    /// Useful when each hop needs a different scope. E.g. neighbours active on
    /// Monday, then *their* neighbours active on Tuesday:
    ///
    /// ```text
    /// node(name: "A") { neighbours { select(expr: {view: [{window: {...monday...}}]}) {
    ///   list { neighbours { select(expr: {view: [{window: {...tuesday...}}]}) {
    ///     list { name }
    ///   } } }
    /// } } }
    /// ```
    ///
    /// Contrast with `filter`, which persists the scope through subsequent ops.
    pub async fn select(
        &self,
        #[graphql(
            desc = "Filter expression: node predicates, graph views, or and/or/not combinations (and = intersection). Expressions that test edges are rejected."
        )]
        expr: GqlFilter,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        blocking_compute(move || {
            let filtered = self_clone.nn.select(expr)?;
            Ok(self_clone.update(filtered.into_dyn()))
        })
        .await?
    }

    /////////////////////
    //// Traversals /////
    /////////////////////

    /// Returns the neighbouring nodes reachable one further hop from this path
    /// (both directions), as a flat `PathFromNode`.
    pub async fn neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.nn.neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Returns the in-neighbours reachable one further hop from this path, as a
    /// flat `PathFromNode`.
    pub async fn in_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.nn.in_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Returns the out-neighbours reachable one further hop from this path, as a
    /// flat `PathFromNode`.
    pub async fn out_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromNode, GQLError> {
        let base = self.nn.out_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromNode::new(narrowed));
        }
        Ok(GqlPathFromNode::new(base))
    }

    /// Returns the incident edges (both directions) of the nodes in this path,
    /// as a flat `Edges` collection.
    pub async fn edges(&self) -> GqlEdges {
        GqlEdges::new(self.nn.edges())
    }

    /// Returns the incoming edges of the nodes in this path, as a flat `Edges`
    /// collection.
    pub async fn in_edges(&self) -> GqlEdges {
        GqlEdges::new(self.nn.in_edges())
    }

    /// Returns the outgoing edges of the nodes in this path, as a flat `Edges`
    /// collection.
    pub async fn out_edges(&self) -> GqlEdges {
        GqlEdges::new(self.nn.out_edges())
    }
}
