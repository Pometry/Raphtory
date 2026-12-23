//! Resolve a graph version, then refine the caller's permission against that
//! same handle. A replacement may change the active pointer between those steps.

#[cfg(test)]
use super::{pause, Gap};
use super::{Data, GraphWrite, ReadHold};
#[cfg(feature = "vectors")]
use crate::model::graph::vectorised_graph::GqlVectorisedGraph;
use crate::{
    auth_policy::{
        DynGraphWithFolder, GraphPermission, GraphPin, MaybeCachedFilteredRead, PermissionLevel,
    },
    graph::{GraphWithVectors, PluginData},
    model::graph::{
        filter_expr_input::GqlFilter,
        filtering::{GraphAccessFilter, HiddenKeys},
        GqlGraphType,
    },
    paths::{ExistingGraphFolder, PathValidationError, UnlockedGraphFolder, ValidGraphPaths},
    permissions::{refine, require_at_least_read, require_graph_write, PermissionError},
    rayon::blocking_compute,
    GQLError,
};
use async_graphql::Context;
use raphtory::{
    db::{
        api::view::{DynamicGraph, Filter, GraphViewOps, IntoDynamic, MaterializedGraph},
        graph::views::property_redacted_graph::PropertyRedaction,
    },
    errors::GraphError,
};
use raphtory_api::core::storage::graph_folder::{GraphFolderError, GraphPaths};
use tracing::error;

tokio::task_local! {
    /// The path, the version asked for and the graph of a read whose policy is refining it.
    static REFINING: (String, Option<u32>, GraphWithVectors);
}

/// The graph a read of `path` at `version` holds while its policy refines it.
fn refining_graph(path: &str, version: Option<u32>) -> Option<GraphWithVectors> {
    let held = REFINING.try_with(|(held, asked, graph)| {
        (held == path && *asked == version).then(|| graph.clone())
    });
    held.ok().flatten()
}

impl Data {
    /// Load the active graph for an already authorised caller. Bypasses read holds
    /// and permission checks. Resolvers must use the permission-aware methods.
    pub async fn get_graph_unchecked(&self, path: &str) -> Result<GraphWithVectors, GQLError> {
        // With no read hold, a read that names no version holds the active one.
        if !self.work_dir().has_read_hold() {
            if let Some(graph) = refining_graph(path, None) {
                return Ok(graph);
            }
        }

        self.load_version(path, None).await
    }

    /// Resolve a read against the extension's visibility rules. Explicit versions
    /// must pass the read gate. Only read-only graphs can serve historical versions.
    pub(super) async fn get_graph_version(
        &self,
        path: &str,
        mut version: Option<u32>,
    ) -> Result<GraphWithVectors, GQLError> {
        // A policy refining this read gets the graph the read holds, not a reload.
        if let Some(graph) = refining_graph(path, version) {
            return Ok(graph);
        }
        let named = version;
        if self.work_dir().has_read_hold() {
            let active = match self.inner.cache.get(path) {
                Some(graph) => graph.folder().version(),
                None => {
                    let work_dir = self.inner.work_dir.read().await.into();
                    ExistingGraphFolder::try_from(work_dir, path)?.version()
                }
            };
            match self.inner.work_dir.hold(path, active) {
                Some(ReadHold::Hidden) => {
                    return Err(PathValidationError::GraphNotExistsError(path.into()).into())
                }
                // Pinned even at the active version: a swap may land before the fetch.
                Some(ReadHold::At(held)) => version = version.or(Some(held)),
                None => {}
            }
        }
        if let Some(named) = named.filter(|named| !self.inner.work_dir.reads(path, *named)) {
            return Err(GraphError::from(GraphFolderError::VersionNotFound(named)).into());
        }
        self.load_version(path, version).await
    }

    /// A cache hit needs no directory lock. On a miss, wait out any replacement
    /// before taking the lock it needs to finish.
    async fn load_version(
        &self,
        path: &str,
        version: Option<u32>,
    ) -> Result<GraphWithVectors, GQLError> {
        let cache = &self.inner.cache;
        if let Some(graph) = cache.get(path) {
            if version.is_none_or(|v| graph.folder().version() == v) {
                return Ok(graph);
            }
        }
        if let Some(version) = version.filter(|_| self.is_read_only(path)) {
            if let Some(graph) = cache.get_version(path, version) {
                return Ok(graph);
            }
        }
        self.inner.held_reloads.wait(path).await;
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let active = folder.version();
        let Some(version) = version else {
            return Ok(cache
                .get_or_insert(path, self.read_active_from_disk(folder))
                .await?);
        };
        if active != version {
            return self.read_old_version(path, folder, version, active).await;
        }
        // Never cache one handle under two keys. A swap between checking the
        // pointer and filling the active key can make this an old-version read.
        #[cfg(test)]
        pause::at(Gap::ExactVersionActive).await;
        let graph = cache
            .get_or_insert(path, self.read_active_from_disk(folder.clone()))
            .await?;
        let active = graph.folder().version();
        if active == version {
            return Ok(graph);
        }
        drop(graph);
        self.read_old_version(path, folder, version, active).await
    }

    async fn read_old_version(
        &self,
        path: &str,
        folder: ExistingGraphFolder,
        version: u32,
        active: u32,
    ) -> Result<GraphWithVectors, GQLError> {
        if !self.is_read_only(path) {
            return Err(GQLError::VersionUnsupported {
                graph: path.into(),
                version,
                active,
            });
        }
        let folder = folder.with_version(version)?;
        Ok(self
            .inner
            .cache
            .get_or_insert_version(path, version, self.open_folder(folder, true))
            .await?)
    }

    /// What reads through the write handle `graph` see instead of it: what a read hold gives,
    /// when that is another version.
    pub(crate) async fn read_view(
        &self,
        graph: &GraphWithVectors,
    ) -> Result<Option<GraphWithVectors>, GQLError> {
        let path = graph.folder().local_path();
        let active = graph.folder().version();
        let version = match self.inner.work_dir.hold(path, active) {
            None => return Ok(None),
            Some(ReadHold::Hidden) => {
                return Err(PathValidationError::GraphNotExistsError(path.into()).into())
            }
            Some(ReadHold::At(held)) if held == active => return Ok(None),
            Some(ReadHold::At(held)) => held,
        };

        // Invalidation can hold both the active key and the reload barrier until this
        // write handle drops. A different held version needs only its own cache key.
        if self.is_read_only(path) {
            if let Some(held) = self.inner.cache.get_version(path, version) {
                return Ok(Some(held));
            }
        }
        // A namespace writer may already be waiting for the invalidator's cache
        // guard. Never wait behind that writer while retaining the handle.
        let work_dir = self
            .inner
            .work_dir
            .try_read()
            .ok_or_else(|| Self::claimed(path))?;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        self.read_old_version(path, folder, version, active)
            .await
            .map(Some)
    }

    /// The version readers of `folder` get when they name none.
    pub(crate) async fn served_active(
        &self,
        folder: &UnlockedGraphFolder,
    ) -> Result<u32, GQLError> {
        // Standalone reads need only the active pointer.
        if !self.work_dir().has_read_hold() {
            let folder = folder.clone();
            let active = blocking_compute(move || folder.root().active_version());
            return Ok(active.await??);
        }
        let work_dir = self.inner.work_dir.read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, folder.local_path())?;
        Ok(folder.served()?.version())
    }

    /// Plugin data for the requested version. With `None`, use the version visible to readers.
    pub async fn plugin_data(
        &self,
        path: &str,
        version: Option<u32>,
    ) -> Result<PluginData, GQLError> {
        Ok(self
            .get_graph_version(path, version)
            .await?
            .plugin_data()
            .clone())
    }

    /// Whether `filter` can be applied to the graph at `path`. Policies use it to
    /// tell a per-caller value that cannot be compared from a grant that is wrong:
    /// the error says which of the two it was.
    ///
    /// # ⚠ Does no permission check — the caller must already have authorised `path`.
    /// Loading and error reporting here would otherwise reveal whether a graph exists.
    pub async fn access_filter_applies(
        &self,
        path: &str,
        version: Option<u32>,
        filter: &GqlFilter,
    ) -> Result<(), AccessFilterError> {
        let graph = self
            .get_graph_version(path, version)
            .await
            .map_err(AccessFilterError::Load)?
            .graph()
            .clone()
            .into_dynamic();
        let filter = filter.clone();
        blocking_compute(move || graph.filter(filter).map(|_| ()))
            .await
            .map_err(|error| AccessFilterError::Load(error.into()))?
            .map_err(AccessFilterError::DoesNotApply)
    }

    /// Loads and filters the graph, pinned in the cache until the [`GraphPin`] drops.
    /// `version` is the version to read; `None` follows the version visible to readers.
    ///
    /// ⚠ Skips permission checks: `filter` must come from an already-verified permission.
    pub async fn load_filtered_pinned(
        &self,
        path: &str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<(DynGraphWithFolder, GraphPin), GQLError> {
        let gwv = self.get_graph_version(path, version).await?;
        Self::filter_loaded(gwv, graph_type, filter).await
    }

    /// [`Self::load_filtered_pinned`] for a graph already loaded.
    async fn filter_loaded(
        gwv: GraphWithVectors,
        graph_type: Option<GqlGraphType>,
        filter: Option<&GraphAccessFilter>,
    ) -> Result<(DynGraphWithFolder, GraphPin), GQLError> {
        let typed_graph = match (graph_type, gwv.graph()) {
            (Some(GqlGraphType::Event), MaterializedGraph::PersistentGraph(graph)) => {
                MaterializedGraph::from(graph.event_graph())
            }
            (Some(GqlGraphType::Persistent), MaterializedGraph::EventGraph(graph)) => {
                MaterializedGraph::from(graph.persistent_graph())
            }
            (_, graph) => graph.clone(),
        };

        let raw = typed_graph.into_dynamic();
        let graph = match filter {
            Some(f) => apply_access_filter(raw, f).await?,
            None => raw,
        };
        let view = DynGraphWithFolder::new(gwv.folder().clone(), graph);
        Ok((view, GraphPin::new(gwv)))
    }

    /// Resolve once for both policy refinement and plugin data. Refine even a
    /// failed load before returning its error, so a denial hides missing graphs.
    async fn load_refined(
        &self,
        ctx: &Context<'_>,
        path: &str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        perm: GraphPermission,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph, PluginData), GQLError> {
        let loaded = self.get_graph_version(path, version).await;
        // A held read can span policy cache invalidation. Key the refined
        // view by the version it loaded to prevent stale current reads.
        let version = if self.work_dir().has_read_hold() {
            version.or_else(|| loaded.as_ref().ok().map(|graph| graph.folder().version()))
        } else {
            version
        };
        let refining = refine(ctx, &self.auth_policy, path, version, graph_type, perm);
        let graph = match loaded {
            Ok(graph) => graph,
            Err(error) => {
                refining.await?;
                return Err(error);
            }
        };
        let refined = REFINING
            .scope((path.to_owned(), version, graph.clone()), refining)
            .await?;
        let plugin_data = graph.plugin_data().clone();
        let view = match refined {
            MaybeCachedFilteredRead::FromCache(prepared) => prepared,
            MaybeCachedFilteredRead::Filter(filter) => {
                Self::filter_loaded(graph, graph_type, filter.as_ref())
                    .await?
                    .0
            }
        };
        let (folder, graph) = view.into_parts();
        Ok((folder, graph, plugin_data))
    }

    /// For the `graph()` resolver: permission denial → `Ok(None)` (null to client, hides
    /// existence and access level). Load failure → `Err` (graph was deleted, etc.).
    /// `version` is the version of the graph's data folder to read; `None` is the active one.
    /// Comes with the plugin data of the served graph the view is of.
    pub async fn get_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
        version: Option<u32>,
    ) -> Result<Option<(UnlockedGraphFolder, DynamicGraph, PluginData)>, GQLError> {
        let graph = self
            .prepare_graph_with_read_permission(ctx, path, graph_type, version)
            .await?;
        if let Some((folder, _, _)) = &graph {
            self.served(ctx, path, folder.version());
        }
        Ok(graph)
    }

    /// Apply the same access checks and filters as [`Self::get_graph_with_read_permission`]
    /// without reporting a read. Resolvers with additional acceptance checks must report
    /// the returned folder's version only after those checks succeed.
    pub async fn prepare_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
        version: Option<u32>,
    ) -> Result<Option<(UnlockedGraphFolder, DynamicGraph, PluginData)>, GQLError> {
        let Ok(perm) = require_at_least_read(ctx, &self.auth_policy, path) else {
            return Ok(None);
        };
        match self
            .load_refined(ctx, path, version, graph_type, perm)
            .await
        {
            Ok(graph) => Ok(Some(graph)),
            Err(GQLError::Permission(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// For resolvers that must surface the specific denial reason (`receive_graph`,
    /// `create_subgraph`). A caller with no namespace visibility gets "does not exist"
    /// (hides graph existence). A caller who can already see the graph in listings gets
    /// "Access denied" (they already know it's there; now they know they need READ).
    pub(crate) async fn get_graph_requiring_read(
        &self,
        ctx: &Context<'_>,
        path: &str,
        graph_type: Option<GqlGraphType>,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph), GQLError> {
        let perm = require_at_least_read(ctx, &self.auth_policy, path)?;
        let (folder, graph, _) = self.load_refined(ctx, path, None, graph_type, perm).await?;
        self.served(ctx, path, folder.version());
        Ok((folder, graph))
    }

    /// Checks read permission then returns the raw `GraphWithVectors` (unfiltered).
    /// Use for copy/move operations where the caller needs the raw storage handle —
    /// O(1) Arc clone, no materialization. Row filters are intentionally not applied:
    /// the destination will have its own access controls.
    pub(crate) async fn get_raw_graph_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
    ) -> Result<GraphWithVectors, GQLError> {
        let res = require_at_least_read(ctx, &self.auth_policy, path)?;
        if res.level() < PermissionLevel::Read {
            return Err(PermissionError::GraphUnfilteredReadRequired {
                graph: path.to_string(),
            }
            .into());
        }
        let graph = self.get_graph_version(path, None).await?;
        self.served(ctx, path, graph.folder().version());
        Ok(graph)
    }

    /// Checks write permission then returns the raw `GraphWithVectors` for mutation operations.
    pub async fn get_graph_with_write_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
        write: GraphWrite,
    ) -> Result<GraphWithVectors, GQLError> {
        require_graph_write(ctx, &self.auth_policy, path)?;
        self.check_write(path, write)?;
        let graph = self.get_graph_unchecked(path).await?;
        #[cfg(test)]
        pause::at(Gap::WriteHandleLoaded).await;
        Ok(graph)
    }

    /// Opens the version active now: a swap may have moved the pointer since `folder` was pinned.
    pub(super) async fn read_active_from_disk(
        &self,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        let active = folder.root().active_version()?;
        let folder = if active == folder.version() {
            folder
        } else {
            folder.with_version(active)?
        };
        self.read_graph_from_disk(folder).await
    }

    pub(super) async fn read_graph_from_disk(
        &self,
        folder: ExistingGraphFolder,
    ) -> Result<GraphWithVectors, GraphError> {
        let read_only = self.is_read_only(folder.local_path());
        self.open_folder(folder, read_only).await
    }

    pub(super) async fn open_folder(
        &self,
        folder: ExistingGraphFolder,
        read_only: bool,
    ) -> Result<GraphWithVectors, GraphError> {
        GraphWithVectors::read_from_folder(
            folder,
            #[cfg(feature = "vectors")]
            &self.inner.vector_cache,
            self.inner.graph_args.clone(),
            read_only,
        )
        .await
    }

    /// Checks read permission then returns the vectorised graph, if any.
    /// Returns `None` for filtered-access users: embeddings are computed from the full graph
    /// and search results cannot be retroactively row-filtered.
    #[cfg(feature = "vectors")]
    pub(crate) async fn get_vectors_with_read_permission(
        &self,
        ctx: &Context<'_>,
        path: &str,
    ) -> Result<Option<GqlVectorisedGraph>, GQLError> {
        let perm = require_at_least_read(ctx, &self.auth_policy, path)?;
        if matches!(perm, GraphPermission::Read { filter: Some(_) }) {
            return Ok(None);
        }
        let graph = self.get_graph_version(path, None).await?;
        self.served(ctx, path, graph.folder().version());
        Ok(graph.vectors().cloned().map(|g| g.into()))
    }
}

/// Why a grant's row filter cannot be applied to a graph.
#[derive(thiserror::Error, Debug)]
pub enum AccessFilterError {
    /// The filter does not fit the graph: a value of the wrong type for a property, say.
    #[error("the filter does not fit the graph: {0}")]
    DoesNotApply(#[source] GraphError),
    /// The graph could not be loaded.
    #[error(transparent)]
    Load(GQLError),
}

fn build_redaction(filter: &GraphAccessFilter) -> PropertyRedaction {
    let hp = filter.hidden_properties.as_ref();
    let hm = filter.hidden_metadata.as_ref();
    fn collect(
        keys: Option<&HiddenKeys>,
        pick: fn(&HiddenKeys) -> Option<&Vec<String>>,
    ) -> std::collections::HashSet<String> {
        keys.and_then(pick)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    }
    PropertyRedaction {
        node_hidden_props: collect(hp, |h| h.node.as_ref()),
        node_hidden_meta: collect(hm, |h| h.node.as_ref()),
        edge_hidden_props: collect(hp, |h| h.edge.as_ref()),
        edge_hidden_meta: collect(hm, |h| h.edge.as_ref()),
        graph_hidden_props: collect(hp, |h| h.graph.as_ref()),
        graph_hidden_meta: collect(hm, |h| h.graph.as_ref()),
    }
}

async fn apply_access_filter(
    graph: DynamicGraph,
    f: &GraphAccessFilter,
) -> Result<DynamicGraph, GQLError> {
    let graph = if let Some(row_filter) = f.filter.clone() {
        blocking_compute(move || {
            graph
                .filter(row_filter)
                .map(|g| g.into_dynamic())
                .map_err(|e| {
                    // The stage is logged with the engine's own message; the caller only learns that
                    // the grant is at fault, never what the filter said.
                    match e {
                        GraphError::InvalidFilter(_) => {
                            error!(error = %e, "access filter conversion failed")
                        }
                        _ => error!(error = %e, "access filter application failed"),
                    }
                    GQLError::AccessFilterMisconfigured
                })
        })
        .await??
    } else {
        graph
    };

    let redaction = build_redaction(f);
    if redaction.has_restrictions() {
        Ok(graph.exclude_properties(&redaction).into_dynamic())
    } else {
        Ok(graph)
    }
}
