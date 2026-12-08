use crate::{
    model::{
        graph::{
            collection::{check_list_allowed, check_page_limit},
            filter_expr_input::GqlFilter,
            nested_edges::GqlNestedEdges,
            node::{GqlDegreeBounds, GqlNode, DEFAULT_DEGREE_THRESHOLD},
            path_from_graph::GqlPathFromGraph,
            timeindex::{GqlEventTime, GqlTimeInput},
            windowset::GqlNodesWindowSet,
            GqlAlignmentUnit, WindowDuration,
        },
        sorting::NodeSortBy,
    },
    rayon::blocking_compute,
    GQLError,
};
use async_graphql::{Context, Result};
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields};
use raphtory::{
    core::utils::time::TryIntoInterval,
    db::{
        api::{
            state::ops::DynNodeFilter,
            view::{filter_ops::Select, DynamicGraph, Filter},
        },
        graph::nodes::{IntoDynNodes, Nodes},
    },
    prelude::*,
};
use raphtory_api::core::utils::time::IntoTime;
use rayon::iter::ParallelIterator;

/// A lazy collection of nodes from a graph view. Supports all the same view
/// transforms as `Graph` (window, layer, filter, ...) plus pagination and
/// sorting. Iterated via `list` / `page` / `ids` / `count`.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "Nodes")]
pub struct GqlNodes {
    pub(crate) nn: Nodes<'static, DynamicGraph, DynamicGraph, DynNodeFilter<'static>>,
}

impl GqlNodes {
    fn update<N: IntoDynNodes>(&self, nodes: N) -> Self {
        GqlNodes::new(nodes)
    }
}

impl GqlNodes {
    pub(crate) fn new<N: IntoDynNodes>(nodes: N) -> Self {
        Self {
            nn: nodes.into_dyn(),
        }
    }

    fn iter(&self) -> Box<dyn Iterator<Item = GqlNode> + '_> {
        let iter = self.nn.iter_owned_unlocked().map(GqlNode::from);
        Box::new(iter)
    }
}

#[ResolvedObjectFields]
impl GqlNodes {
    ////////////////////////
    // LAYERS AND WINDOWS //
    ////////////////////////

    /// Return a view of the nodes containing only the default edge layer.
    pub async fn default_layer(&self) -> Self {
        self.update(self.nn.default_layer())
    }

    /// Return a view of the nodes containing all layers specified.
    pub async fn layers(
        &self,
        #[graphql(desc = "Layer names to include.")] names: Vec<String>,
    ) -> Self {
        self.update(self.nn.valid_layers(names))
    }

    /// Return a view of the nodes containing all layers except those specified.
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

    /// Return a view of the nodes containing the specified layer.
    pub async fn layer(&self, #[graphql(desc = "Layer name to include.")] name: String) -> Self {
        self.update(self.nn.valid_layers(name))
    }

    /// Return a view of the nodes containing all layers except those specified.
    pub async fn exclude_layer(
        &self,
        #[graphql(desc = "Layer name to exclude.")] name: String,
    ) -> Self {
        self.update(self.nn.exclude_valid_layers(name))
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
    ) -> Result<GqlNodesWindowSet, GQLError> {
        let window = window.try_into_interval()?;
        let step = step.map(|x| x.try_into_interval()).transpose()?;
        let ws = if let Some(unit) = alignment_unit {
            self.nn.rolling_aligned(window, step, unit.into())?
        } else {
            self.nn.rolling(window, step)?
        };
        Ok(GqlNodesWindowSet::new(ws))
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
    ) -> Result<GqlNodesWindowSet, GQLError> {
        let step = step.try_into_interval()?;
        let ws = if let Some(unit) = alignment_unit {
            self.nn.expanding_aligned(step, unit.into())?
        } else {
            self.nn.expanding(step)?
        };
        Ok(GqlNodesWindowSet::new(ws))
    }

    /// Create a view of the node including all events between the specified start (inclusive) and end (exclusive).
    pub async fn window(
        &self,
        #[graphql(desc = "Inclusive lower bound.")] start: GqlTimeInput,
        #[graphql(desc = "Exclusive upper bound.")] end: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.window(start.into_time(), end.into_time()))
    }

    /// Create a view of the nodes including all events at a specified time.
    pub async fn at(
        &self,
        #[graphql(desc = "Instant to pin the view to.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.at(time.into_time()))
    }

    /// Create a view of the nodes including all events at the latest time.
    pub async fn latest(&self) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.latest())).await?)
    }

    /// Create a view of the nodes including all events that are valid at the specified time.
    pub async fn snapshot_at(
        &self,
        #[graphql(desc = "Instant at which entities must be valid.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.snapshot_at(time.into_time()))
    }

    /// Create a view of the nodes including all events that are valid at the latest time.
    pub async fn snapshot_latest(&self) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.update(self_clone.nn.snapshot_latest())).await?)
    }

    /// Create a view of the nodes including all events before specified end time (exclusive).
    pub async fn before(
        &self,
        #[graphql(desc = "Exclusive upper bound.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.before(time.into_time()))
    }

    /// Create a view of the nodes including all events after the specified start time (exclusive).
    pub async fn after(
        &self,
        #[graphql(desc = "Exclusive lower bound.")] time: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.after(time.into_time()))
    }

    /// Set the start of the window to the larger of a specified start time and self.start().
    pub async fn shrink_start(
        &self,
        #[graphql(desc = "Proposed new start (TimeInput); ignored if it would widen the window.")]
        start: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.shrink_start(start.into_time()))
    }

    /// Set the end of the window to the smaller of a specified end and self.end().
    pub async fn shrink_end(
        &self,
        #[graphql(desc = "Proposed new end (TimeInput); ignored if it would widen the window.")]
        end: GqlTimeInput,
    ) -> Self {
        self.update(self.nn.shrink_end(end.into_time()))
    }

    /// Filter nodes by node type.
    pub async fn type_filter(
        &self,
        #[graphql(desc = "Node-type names to keep.")] node_types: Vec<String>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.update(self_clone.nn.type_filter(&node_types)))
                .await?,
        )
    }

    /////////////////
    //// Sorting ////
    /////////////////

    /// Sort the nodes. Multiple criteria are applied lexicographically (ties on the
    /// first key break to the second, etc.).
    pub async fn sorted(
        &self,
        #[graphql(
            desc = "Ordered list of sort keys. Each entry chooses exactly one of `id` / `name` / `type` / `time` / `property`, with an optional `reverse: true` to flip order."
        )]
        sort_bys: Vec<NodeSortBy>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        blocking_compute(move || {
            // A key that sets none or several of the mutually exclusive fields
            // is rejected here rather than silently ignored.
            let sort_bys = sort_bys
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(GqlNodes::new(self_clone.nn.sorted(&sort_bys)))
        })
        .await?
    }

    ////////////////////////
    //// TIME QUERIES //////
    ////////////////////////

    /// Returns the start time of the window. The timestamp is null if there is no window.
    pub async fn start(&self) -> GqlEventTime {
        self.nn.start().into()
    }

    /// Returns the end time of the window. The timestamp is null if there is no window.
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

    ///////////////////
    //// METRICS //////
    ///////////////////

    /// The degree (number of incident edges) of every node, in collection order.
    pub async fn degree(&self, ctx: &Context<'_>) -> Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.degree().collect_vec()).await?)
    }

    /// The in-degree (number of incoming edges) of every node, in collection order.
    pub async fn in_degree(&self, ctx: &Context<'_>) -> Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.in_degree().collect_vec()).await?)
    }

    /// The out-degree (number of outgoing edges) of every node, in collection order.
    pub async fn out_degree(&self, ctx: &Context<'_>) -> Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.out_degree().collect_vec()).await?)
    }

    /// Bounds on the degree of every node, in collection order; see `Node.approximateDegree`.
    pub async fn approximate_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .degree_bounds(threshold)
                .into_par_iter_values()
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// Bounds on the in-degree of every node, in collection order; see `Node.approximateInDegree`.
    pub async fn approximate_in_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .in_degree_bounds(threshold)
                .into_par_iter_values()
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// Bounds on the out-degree of every node, in collection order; see `Node.approximateOutDegree`.
    pub async fn approximate_out_degree(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Maximum number of adjacency entries to walk for an exact count; above it, bounds are returned instead. Defaults to 1000."
        )]
        threshold: Option<usize>,
    ) -> Result<Vec<GqlDegreeBounds>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        let threshold = threshold.unwrap_or(DEFAULT_DEGREE_THRESHOLD);
        Ok(blocking_compute(move || {
            self_clone
                .nn
                .out_degree_bounds(threshold)
                .into_par_iter_values()
                .map(GqlDegreeBounds::from)
                .collect()
        })
        .await?)
    }

    /// The number of edge updates incident to every node, in collection order.
    pub async fn edge_history_count(&self, ctx: &Context<'_>) -> Result<Vec<usize>> {
        // Columnar metric over every member — unbounded, so honour the
        // same list guard as `list`/`ids`.
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.nn.edge_history_count().collect_vec()).await?)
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
                let mut it = self_clone.nn.properties().into_iter_values();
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
                let mut it = self_clone.nn.metadata().into_iter_values();
                it
            }
            .next()
            .map(|p| p.keys().map(|k| k.to_string()).collect())
            .unwrap_or_default()
        })
        .await?)
    }

    /// Number of nodes in the current view.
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
    ) -> Result<Vec<GqlNode>> {
        check_page_limit(ctx, limit)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let start = page_index.unwrap_or(0) * limit + offset.unwrap_or(0);
            self_clone.iter().skip(start).take(limit).collect()
        })
        .await?)
    }

    /// Materialise every node in the view. Rejected by the server when bulk list
    /// endpoints are disabled; use `page` for paginated access instead.
    pub async fn list(&self, ctx: &Context<'_>) -> Result<Vec<GqlNode>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.iter().collect()).await?)
    }

    /// Every node's id (name) as a flat list of strings. Rejected by the server when
    /// bulk list endpoints are disabled.
    pub async fn ids(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        check_list_allowed(ctx)?;
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.nn.iter_unlocked().map(|nn| nn.name()).collect())
                .await?,
        )
    }

    /// Keep every node in the collection and scope what is reached through them
    /// by `expr`: their neighbours, edges, degrees and properties all see the
    /// filtered graph, and so does every later traversal.
    ///
    /// Useful when you want one scoping rule to apply across the whole query.
    /// E.g. restricting everything to a specific week:
    ///
    /// ```text
    /// nodes { filter(expr: {view: [{window: {start: 1234, end: 5678}}]}) {
    ///   list { neighbours { list { name } } }   # neighbours still windowed
    /// } }
    /// ```
    ///
    /// Contrast with `select`, which keeps only the nodes matching `expr` and
    /// is not carried through.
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

    /// Narrow the collection to nodes matching `expr`, but only at this step —
    /// subsequent traversals out of these nodes see the unfiltered graph again.
    ///
    /// Useful when you want different scopes at different hops. E.g. nodes
    /// active on Monday, then their neighbours active on Tuesday, then *those*
    /// neighbours active on Wednesday:
    ///
    /// ```text
    /// nodes { select(expr: {view: [{window: {...monday...}}]}) {
    ///   list { neighbours { select(expr: {view: [{window: {...tuesday...}}]}) {
    ///     list { neighbours { select(expr: {view: [{window: {...wednesday...}}]}) {
    ///       list { name }
    ///     } } }
    ///   } } }
    /// } }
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

    /// Returns the neighbouring nodes of each node in the collection.
    pub async fn neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromGraph, GQLError> {
        let base = self.nn.neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromGraph::new(narrowed));
        }
        Ok(GqlPathFromGraph::new(base))
    }

    /// Returns the in-neighbours of each node in the collection.
    pub async fn in_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromGraph, GQLError> {
        let base = self.nn.in_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromGraph::new(narrowed));
        }
        Ok(GqlPathFromGraph::new(base))
    }

    /// Returns the out-neighbours of each node in the collection.
    pub async fn out_neighbours(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlPathFromGraph, GQLError> {
        let base = self.nn.out_neighbours();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlPathFromGraph::new(narrowed));
        }
        Ok(GqlPathFromGraph::new(base))
    }

    /// Returns the incident edges (both directions) of each node in the collection.
    pub async fn edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNestedEdges, GQLError> {
        let base = self.nn.edges();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlNestedEdges::new(narrowed));
        }
        Ok(GqlNestedEdges::new(base))
    }

    /// Returns the incoming edges of each node in the collection.
    pub async fn in_edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNestedEdges, GQLError> {
        let base = self.nn.in_edges();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlNestedEdges::new(narrowed));
        }
        Ok(GqlNestedEdges::new(base))
    }

    /// Returns the outgoing edges of each node in the collection.
    pub async fn out_edges(
        &self,
        #[graphql(
            desc = "Keep only the results matching this expression at this step; later traversals see the unfiltered graph again."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNestedEdges, GQLError> {
        let base = self.nn.out_edges();
        if let Some(expr) = select {
            let narrowed = blocking_compute(move || base.select(expr)).await??;
            return Ok(GqlNestedEdges::new(narrowed));
        }
        Ok(GqlNestedEdges::new(base))
    }
}
