use crate::{
    auth_policy::GraphPin,
    data::Data,
    graph::{GraphWithVectors, PluginData},
    model::{
        algorithms::GqlAlgorithms,
        graph::{
            edge::GqlEdge,
            edges::GqlEdges,
            filter_expr_input::GqlFilter,
            node::GqlNode,
            node_id::GqlNodeId,
            nodes::GqlNodes,
            property::{GqlMetadata, GqlProperties},
            timeindex::{GqlEventTime, GqlTimeInput},
            windowset::GqlGraphWindowSet,
            GqlAlignmentUnit, WindowDuration,
        },
        schema::graph_schema::GraphSchema,
    },
    paths::{UnlockedGraphFolder, ValidGraphPaths},
    rayon::{blocking_compute, blocking_write},
    GQLError,
};
use async_graphql::Context;
use dynamic_graphql::{ResolvedObject, ResolvedObjectFields, Result};
use itertools::Itertools;
use raphtory::{
    core::{
        entities::nodes::node_ref::{AsNodeRef, NodeRef},
        utils::time::TryIntoInterval,
    },
    db::{
        api::view::{
            filter_ops::Select, DynamicGraph, Filter, IntoDynamic, NodeViewOps, StaticGraphViewOps,
            TimeOps,
        },
        graph::node::NodeView,
    },
    prelude::*,
};
use raphtory_api::core::{
    storage::{graph_folder::GraphPaths, timeindex::AsTime},
    utils::time::IntoTime,
};
use raphtory_storage::core_ops::CoreGraphOps;
use std::{collections::HashSet, convert::Into};

/// A view of a Raphtory graph. Every field here returns either data from the
/// view or a derived view (`window`, `layer`, `at`, `filter`, ...) that you can
/// keep chaining. Views are cheap — they don't copy the underlying data.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "Graph")]
pub struct GqlGraph {
    path: UnlockedGraphFolder,
    pub(crate) graph: DynamicGraph,
    plugin_data: PluginData,
    /// Keeps the served graph cached while this view, or one derived from it, is in use.
    pin: Option<GraphPin>,
}

impl From<GraphWithVectors> for GqlGraph {
    fn from(value: GraphWithVectors) -> Self {
        GqlGraph::new(value.folder().clone(), value.graph().clone()).pinned(GraphPin::new(value))
    }
}

impl GqlGraph {
    pub fn new<G: StaticGraphViewOps + IntoDynamic>(path: UnlockedGraphFolder, graph: G) -> Self {
        Self {
            path,
            graph: graph.into_dynamic(),
            plugin_data: PluginData::default(),
            pin: None,
        }
    }

    /// This view of the served graph `pin` holds, with that graph's plugin data.
    pub(crate) fn pinned(self, pin: GraphPin) -> Self {
        Self {
            plugin_data: pin.plugin_data().clone(),
            pin: Some(pin),
            ..self
        }
    }

    /// The view this object resolves against, for schema extensions that read it directly.
    pub fn graph(&self) -> &DynamicGraph {
        &self.graph
    }

    /// The served graph's plugin data; views derived from it share it.
    pub fn plugin_data(&self) -> &PluginData {
        &self.plugin_data
    }

    /// Whether an access policy limits what the caller reads of this graph (a row filter or
    /// hidden properties), as opposed to views the caller applied.
    pub fn access_restricted(&self, ctx: &Context<'_>) -> Result<bool, GQLError> {
        match ctx.data_unchecked::<Data>().auth_policy.as_ref() {
            None => Ok(false),
            Some(policy) => Ok(!policy.full_read(ctx, self.path.local_path())?),
        }
    }

    pub(crate) fn apply<F, G>(&self, graph_operation: F) -> Self
    where
        F: FnOnce(&DynamicGraph) -> G,
        G: StaticGraphViewOps + IntoDynamic,
    {
        Self {
            path: self.path.clone(),
            graph: graph_operation(&self.graph).into_dynamic(),
            plugin_data: self.plugin_data.clone(),
            pin: self.pin.clone(),
        }
    }
}

#[ResolvedObjectFields]
impl GqlGraph {
    ////////////////////////
    // LAYERS AND WINDOWS //
    ////////////////////////

    /// Returns the names of all layers in the graphview.
    /// Distinct layer names observed in the current view — any layer that has at
    /// least one edge event visible here. Excludes layers that exist elsewhere in
    /// the graph but whose edges have been filtered out.
    pub async fn unique_layers(&self) -> Result<Vec<String>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.unique_layers().map_into().collect()).await?)
    }

    /// View restricted to the default layer — where nodes and edges end up
    /// when `addNode` / `addEdge` is called without a `layer` argument.
    /// Useful for separating "unlayered" base-graph events from named-layer
    /// ones.
    pub async fn default_layer(&self) -> GqlGraph {
        self.apply(|g| g.default_layer())
    }

    /// View restricted to the named layers. Updates on any other layer are hidden;
    /// if that leaves a node or edge with no updates left, it disappears from the
    /// view.
    pub async fn layers(
        &self,
        #[graphql(desc = "Layer names to include.")] names: Vec<String>,
    ) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.apply(|g| g.valid_layers(names.clone()))).await?)
    }

    /// View with the named layers hidden. Updates on those layers are removed; if
    /// that leaves a node or edge with no updates left, it disappears from the
    /// view.
    pub async fn exclude_layers(
        &self,
        #[graphql(desc = "Layer names to exclude.")] names: Vec<String>,
    ) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(
            blocking_compute(move || self_clone.apply(|g| g.exclude_valid_layers(names.clone())))
                .await?,
        )
    }

    /// View restricted to a single layer. Convenience form of
    /// `layers(names: [name])` — updates on any other layer are hidden, and
    /// entities with nothing left disappear.
    pub async fn layer(
        &self,
        #[graphql(desc = "Layer name to include.")] name: String,
    ) -> GqlGraph {
        self.apply(|g| g.valid_layers(name.clone()))
    }

    /// View with one layer hidden. Convenience form of
    /// `excludeLayers(names: [name])` — updates on that layer are removed, and
    /// entities with nothing left disappear.
    pub async fn exclude_layer(
        &self,
        #[graphql(desc = "Layer name to exclude.")] name: String,
    ) -> GqlGraph {
        self.apply(|g| g.exclude_valid_layers(name.clone()))
    }

    /// View restricted to a chosen set of nodes and the edges between them. Edges
    /// connecting a selected node to a non-selected node are hidden.
    pub async fn subgraph(
        &self,
        #[graphql(desc = "Node ids to keep.")] nodes: Vec<GqlNodeId>,
    ) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.apply(|g| g.subgraph(nodes.clone()))).await?)
    }

    /// View containing only valid edges — for persistent graphs this drops edges
    /// whose most recent event is a deletion at the latest time of the current
    /// view (a later re-addition would keep them). On event graphs it drops
    /// edges with no addition event in the current view.
    pub async fn valid(&self) -> GqlGraph {
        self.apply(|g| g.valid())
    }

    /// View restricted to nodes with the given node types.
    pub async fn subgraph_node_types(
        &self,
        #[graphql(desc = "Node types to include.")] node_types: Vec<String>,
    ) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            self_clone.apply(|g| g.subgraph_node_types(node_types.clone()))
        })
        .await?)
    }

    /// View with a set of nodes removed (along with any edges touching them).
    pub async fn exclude_nodes(
        &self,
        #[graphql(desc = "Node ids to exclude.")] nodes: Vec<GqlNodeId>,
    ) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let nodes: Vec<NodeRef> = nodes.iter().map(|v| v.as_node_ref()).collect();
            self_clone.apply(|g| g.exclude_nodes(nodes.clone()))
        })
        .await?)
    }

    /// Creates a rolling window with the specified window size and an optional step.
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
    ) -> Result<GqlGraphWindowSet, GQLError> {
        let window = window.try_into_interval()?;
        let step = step.map(|x| x.try_into_interval()).transpose()?;
        let ws = if let Some(unit) = alignment_unit {
            self.graph.rolling_aligned(window, step, unit.into())?
        } else {
            self.graph.rolling(window, step)?
        };
        Ok(GqlGraphWindowSet::new(ws, self.clone()))
    }

    /// Creates an expanding window with the specified step size.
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
    ) -> Result<GqlGraphWindowSet, GQLError> {
        let step = step.try_into_interval()?;
        let ws = if let Some(unit) = alignment_unit {
            self.graph.expanding_aligned(step, unit.into())?
        } else {
            self.graph.expanding(step)?
        };
        Ok(GqlGraphWindowSet::new(ws, self.clone()))
    }

    /// Return a graph containing only the activity between start and end, by default raphtory stores times in milliseconds from the unix epoch.
    pub async fn window(
        &self,
        #[graphql(desc = "Inclusive lower bound.")] start: GqlTimeInput,
        #[graphql(desc = "Exclusive upper bound.")] end: GqlTimeInput,
    ) -> GqlGraph {
        let start = start.into_time();
        let end = end.into_time();
        self.apply(|g| g.window(start, end))
    }

    /// Creates a view including all events at a specified time.
    pub async fn at(
        &self,
        #[graphql(desc = "Instant to pin the view to.")] time: GqlTimeInput,
    ) -> GqlGraph {
        let time = time.into_time();
        self.apply(|g| g.at(time))
    }

    /// Creates a view including all events at the latest time.
    pub async fn latest(&self) -> Result<GqlGraph, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.apply(|g| g.latest())).await?)
    }

    /// Create a view including all events that are valid at the specified time.
    pub async fn snapshot_at(
        &self,
        #[graphql(desc = "Instant at which entities must be valid.")] time: GqlTimeInput,
    ) -> GqlGraph {
        let time = time.into_time();
        self.apply(|g| g.snapshot_at(time))
    }

    /// Create a view including all events that are valid at the latest time.
    pub async fn snapshot_latest(&self) -> GqlGraph {
        self.apply(|g| g.snapshot_latest())
    }

    /// Create a view including all events before a specified end (exclusive).
    pub async fn before(
        &self,
        #[graphql(desc = "Exclusive upper bound.")] time: GqlTimeInput,
    ) -> GqlGraph {
        let time = time.into_time();
        self.apply(|g| g.before(time))
    }

    /// Create a view including all events after a specified start (exclusive).
    pub async fn after(
        &self,
        #[graphql(desc = "Exclusive lower bound.")] time: GqlTimeInput,
    ) -> GqlGraph {
        let time = time.into_time();
        self.apply(|g| g.after(time))
    }

    /// Set the start of the window to the larger of the specified value or current start.
    pub async fn shrink_start(
        &self,
        #[graphql(
            desc = "Proposed new start (TimeInput); has no effect if it would widen the window."
        )]
        start: GqlTimeInput,
    ) -> Self {
        let start = start.into_time();
        self.apply(|g| g.shrink_start(start))
    }

    /// Set the end of the window to the smaller of the specified value or current end.
    pub async fn shrink_end(
        &self,
        #[graphql(
            desc = "Proposed new end (TimeInput); has no effect if it would widen the window."
        )]
        end: GqlTimeInput,
    ) -> Self {
        let end = end.into_time();
        self.apply(|g| g.shrink_end(end))
    }

    ////////////////////////
    //// TIME QUERIES //////
    ////////////////////////

    /// Filesystem creation timestamp (epoch millis) of the graph's on-disk folder
    /// — i.e. when this graph was first saved to the server, not when its earliest
    /// event occurred. Use `earliestTime` for the latter.
    ///
    /// Fails with an error if the file system cannot report it, for example when the
    /// graph's folder is no longer on disk.
    pub async fn created(&self) -> Result<i64, GQLError> {
        Ok(self.path.created().await?)
    }

    /// Time (epoch millis) the graph's metadata file was last accessed, as the
    /// file system records it.
    ///
    /// Fails with an error if the file system cannot report it, for example when the
    /// graph's folder is no longer on disk.
    pub async fn last_opened(&self) -> Result<i64, GQLError> {
        Ok(self.path.last_opened().await?)
    }

    /// Time (epoch millis) the graph was last written to disk: the modification
    /// time of its metadata file. Updates not yet written to disk (for example
    /// before a `flush`) do not change it.
    ///
    /// Fails with an error if the file system cannot report it, for example when the
    /// graph's folder is no longer on disk.
    pub async fn last_updated(&self) -> Result<i64, GQLError> {
        Ok(self.path.last_updated().await?)
    }

    /// Returns the time entry of the earliest activity in the graph.
    pub async fn earliest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.earliest_time().into()).await?)
    }

    /// Returns the time entry of the latest activity in the graph.
    pub async fn latest_time(&self) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.latest_time().into()).await?)
    }

    /// Returns the start time of the window. The timestamp is null if there is no window.
    pub async fn start(&self) -> Result<GqlEventTime, GQLError> {
        Ok(self.graph.start().into())
    }

    /// Returns the end time of the window. The timestamp is null if there is no window.
    pub async fn end(&self) -> Result<GqlEventTime, GQLError> {
        Ok(self.graph.end().into())
    }

    /// Returns the size of the window covered by this view (`end - start`), or null if the view is unbounded.
    pub async fn window_size(&self) -> Result<Option<i64>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.window_size().map(|s| s as i64)).await?)
    }

    /// Check if a layer with the given name is present in the graph.
    pub async fn has_layer(
        &self,
        #[graphql(desc = "Layer name to look for.")] name: String,
    ) -> Result<bool, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.has_layer(name)).await?)
    }

    /// The earliest time at which any edge in this graph is valid.
    ///
    /// * `includeNegative` — if false, edge events with a timestamp `< 0` are
    ///   skipped when computing the minimum. Defaults to true.
    pub async fn earliest_edge_time(
        &self,
        #[graphql(
            desc = "If false, edge events with a timestamp `< 0` are skipped when computing the minimum. Defaults to true."
        )]
        include_negative: Option<bool>,
    ) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let include_negative = include_negative.unwrap_or(true);
            if include_negative {
                // no filtering needed — this is exactly the core accessor
                self_clone.graph.earliest_edge_time().into()
            } else {
                self_clone
                    .graph
                    .edges()
                    .earliest_time()
                    .filter_map(|edge_time| edge_time.filter(|&time| time.t() >= 0))
                    .min()
                    .into()
            }
        })
        .await?)
    }

    /// The latest time at which any edge in this graph is valid.
    pub async fn latest_edge_time(
        &self,
        #[graphql(
            desc = "If false, edge events with a timestamp `< 0` are skipped when computing the maximum. Defaults to true."
        )]
        include_negative: Option<bool>,
    ) -> Result<GqlEventTime, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            let include_negative = include_negative.unwrap_or(true);
            if include_negative {
                // no filtering needed — this is exactly the core accessor
                self_clone.graph.latest_edge_time().into()
            } else {
                self_clone
                    .graph
                    .edges()
                    .latest_time()
                    .filter_map(|edge_time| edge_time.filter(|&time| time.t() >= 0))
                    .max()
                    .into()
            }
        })
        .await?)
    }

    ////////////////////////
    //////// COUNTERS //////
    ////////////////////////

    /// Returns the number of edges in the graph.
    ///
    /// Returns:
    ///     int:
    pub async fn count_edges(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.count_edges()).await?)
    }

    /// Returns the number of temporal edges in the graph.
    pub async fn count_temporal_edges(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.count_temporal_edges()).await?)
    }

    /// Returns the number of nodes in the graph.
    pub async fn count_nodes(&self) -> Result<usize, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || self_clone.graph.count_nodes()).await?)
    }

    ////////////////////////
    //// EXISTS CHECKERS ///
    ////////////////////////

    /// Returns true if a node with the given id exists in this view.
    pub async fn has_node(
        &self,
        #[graphql(desc = "Node id to look up.")] name: GqlNodeId,
    ) -> Result<bool, GQLError> {
        Ok(self.graph.has_node(name))
    }

    /// Returns true if an edge exists between `src` and `dst` in this view, optionally
    /// restricted to a single layer.
    pub async fn has_edge(
        &self,
        #[graphql(desc = "Source node id.")] src: GqlNodeId,
        #[graphql(desc = "Destination node id.")] dst: GqlNodeId,
        #[graphql(
            desc = "Optional; if provided, only checks whether the edge exists on this layer. If null or omitted, any layer counts."
        )]
        layer: Option<String>,
    ) -> Result<bool, GQLError> {
        Ok(match layer {
            Some(name) => self
                .graph
                .layers(name)
                .map(|l| l.has_edge(src, dst))
                .unwrap_or(false),
            None => self.graph.has_edge(src, dst),
        })
    }

    ////////////////////////
    //////// GETTERS ///////
    ////////////////////////

    /// Look up a single node by id. Returns null if the node doesn't exist in this
    /// view.
    pub async fn node(
        &self,
        #[graphql(desc = "Node id.")] name: GqlNodeId,
    ) -> Result<Option<GqlNode>, GQLError> {
        Ok(self.graph.node(name).map(|node| node.into()))
    }

    /// All nodes in this view, optionally narrowed by a filter.
    pub async fn nodes(
        &self,
        #[graphql(
            desc = "Optional filter expression made of node predicates, graph views, or and/or/not combinations (and is an intersection). Expressions that test edges are rejected. If omitted, every node in the view is returned."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlNodes, GQLError> {
        let nn = self.graph.nodes();

        if let Some(sel) = select {
            let narrowed = blocking_compute(move || nn.select(sel)).await??;
            return Ok(GqlNodes::new(narrowed));
        }

        Ok(GqlNodes::new(nn))
    }

    /// Look up a single edge by its endpoint ids. Returns null if no edge exists
    /// between `src` and `dst` in this view.
    pub async fn edge(
        &self,
        #[graphql(desc = "Source node id.")] src: GqlNodeId,
        #[graphql(desc = "Destination node id.")] dst: GqlNodeId,
    ) -> Result<Option<GqlEdge>, GQLError> {
        Ok(self.graph.edge(src, dst).map(|e| e.into()))
    }

    /// All edges in this view, optionally narrowed by a filter.
    pub async fn edges(
        &self,
        #[graphql(
            desc = "Optional filter expression made of edge predicates (including src/dst terms), graph views, or and/or/not combinations (and is an intersection). If omitted, every edge in the view is returned."
        )]
        select: Option<GqlFilter>,
    ) -> Result<GqlEdges, GQLError> {
        let base = self.graph.edges_unlocked();

        if let Some(sel) = select {
            let narrowed = blocking_compute(move || base.select(sel)).await??;
            return Ok(GqlEdges::new(narrowed));
        }

        Ok(GqlEdges::new(base))
    }

    ////////////////////////
    /////// PROPERTIES /////
    ////////////////////////

    /// Returns the properties of the graph.
    pub async fn properties(&self) -> Result<GqlProperties, GQLError> {
        Ok(self.graph.properties().into())
    }

    /// Returns the metadata of the graph.
    pub async fn metadata(&self) -> Result<GqlMetadata, GQLError> {
        Ok(self.graph.metadata().into())
    }

    ////////////////////////
    // GRAPHQL SPECIFIC ////
    ////////////////////////

    //These name/path functions basically can only fail
    //if someone write non-utf characters as a filename

    /// Returns the graph name.
    pub async fn name(&self) -> Result<String, GQLError> {
        Ok(self.path.get_graph_name()?)
    }

    /// Returns path of graph.
    pub async fn path(&self) -> String {
        self.path.local_path().into()
    }

    /// Returns namespace of graph.
    pub async fn namespace(&self) -> String {
        self.path
            .local_path()
            .rsplit_once("/")
            .map_or("", |(prefix, _)| prefix)
            .to_string()
    }

    /// Returns the graph schema.
    pub async fn schema(&self) -> Result<GraphSchema, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || GraphSchema::new(&self_clone.graph)).await?)
    }

    /// Access the algorithms that can be run on this graph view.
    pub async fn algorithm(&self) -> GqlAlgorithms {
        self.graph.clone().into()
    }

    /// Nodes that are neighbours of every node in `selectedNodes`. Returns the
    /// intersection of each selected node's neighbour set (undirected).
    pub async fn shared_neighbours(
        &self,
        #[graphql(
            desc = "Node ids whose common neighbours you want. Ids that do not exist are ignored; returns an empty list if `selectedNodes` is empty or none of its ids exist."
        )]
        selected_nodes: Vec<GqlNodeId>,
    ) -> Result<Vec<GqlNode>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            if selected_nodes.is_empty() {
                return vec![];
            }

            let neighbours: Vec<HashSet<NodeView<DynamicGraph>>> = selected_nodes
                .iter()
                .filter_map(|n| self_clone.graph.node(n))
                .map(|n| {
                    n.neighbours()
                        .collect()
                        .iter()
                        .cloned()
                        .collect::<HashSet<NodeView<DynamicGraph>>>()
                })
                .collect();

            let intersection = neighbours.iter().fold(None, |acc, n| match acc {
                None => Some(n.clone()),
                Some(acc) => Some(acc.intersection(n).cloned().collect()),
            });
            match intersection {
                Some(intersection) => intersection.into_iter().map(|vv| vv.into()).collect(),
                None => vec![],
            }
        })
        .await?)
    }

    /// All node types present in the graph. Mirrors the local
    /// `Graph.get_all_node_types`.
    pub async fn get_all_node_types(&self) -> Result<Vec<String>, GQLError> {
        let self_clone = self.clone();
        Ok(blocking_compute(move || {
            self_clone
                .graph
                .get_all_node_types()
                .into_iter()
                .map(|t| t.to_string())
                .collect()
        })
        .await?)
    }

    /// Copy all nodes and edges of the current graph view into another already-
    /// existing graph stored on the server. The destination graph is preserved
    /// — this only adds; it does not replace.
    pub async fn export_to<'a>(
        &self,
        ctx: &Context<'a>,
        #[graphql(desc = "Destination graph path relative to the root namespace.")] path: String,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let other_g = data
            .get_graph_with_write_permission(ctx, path.as_ref())
            .await?;
        let g = self.graph.clone();
        // A write: on the compute pool a reader of `other_g` can pick this job up while it holds
        // the segment read locks the import needs, and never release them.
        blocking_write(move || {
            // dirty before the import, so what a failed import did write is persisted too
            other_g.set_dirty(true);
            other_g.graph().import_nodes(g.nodes(), true)?;
            other_g.graph().import_edges(g.edges(), true)?;
            Ok::<_, raphtory::errors::GraphError>(())
        })
        .await??;
        data.notify_graph_mutated(&path);
        Ok(true)
    }

    /// Returns a filtered view of the graph. Applies a mixed node/edge filter
    /// expression and narrows nodes, edges, and their properties to what matches.
    pub async fn filter(
        &self,
        #[graphql(
            desc = "Optional filter expression made of node/edge predicates, graph views (window, \
                    layer, ...), or and/or/not combinations of them. `and` is an intersection, \
                    each expression evaluated independently on the same graph and the results \
                    intersected. A `view` expression keeps what exists in the view; to filter \
                    inside a window use `graph.window(..).filter(expr)`. Views alone combine under \
                    `or` and `not` into one view; a `view` beside a predicate cannot appear under \
                    `or`, and `not` distributes first, so `not(or(expr, view))` is accepted where \
                    `not(and(expr, view))` is not. If omitted, applies the identity filter."
        )]
        expr: Option<GqlFilter>,
    ) -> Result<Self, GQLError> {
        let self_clone = self.clone();
        blocking_compute(move || {
            let Some(expr) = expr else {
                return Ok(self_clone.clone());
            };
            let filtered_graph = self_clone.graph.filter(expr)?;
            Ok(Self {
                graph: filtered_graph.into_dynamic(),
                ..self_clone
            })
        })
        .await?
    }

    ////////////////////////
    //////// VERSIONS //////
    ////////////////////////

    /// Version id of the active data snapshot for this graph path.
    pub async fn active_version(&self) -> Result<u32, GQLError> {
        let path = self.path.clone();
        Ok(blocking_compute(move || path.graph_folder().active_version()).await??)
    }

    /// All version ids for this graph, excluding versions that are being modified.
    pub async fn versions(&self) -> Result<Vec<u32>, GQLError> {
        let path = self.path.clone();
        Ok(blocking_compute(move || path.graph_folder().all_versions()).await??)
    }
}
