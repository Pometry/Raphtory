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

        // Fast path without the work_dir guard if the graph is in the cache.
        if let Some(graph) = self.inner.cache.get(path) {
            return Ok(graph);
        }

        // Waited for before the work_dir guard, which whatever replaces the graph needs.
        self.inner.held_reloads.wait(path).await;

        // Acquire the work_dir guard to read the graph from disk.
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;

        Ok(self
            .inner
            .cache
            .get_or_insert(path, self.read_active_from_disk(folder))
            .await?)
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
        let Some(version) = version else {
            return self.get_graph_unchecked(path).await;
        };
        // One handle under two keys would count as in use in both and never be evicted.
        if let Some(graph) = self
            .inner
            .cache
            .get(path)
            .filter(|graph| graph.folder().version() == version)
        {
            return Ok(graph);
        }
        if self.is_read_only(path) {
            if let Some(graph) = self.inner.cache.get_version(path, version) {
                return Ok(graph);
            }
        }
        // A replace that holds reloads would otherwise find the graph loaded again each time.
        self.inner.held_reloads.wait(path).await;
        let work_dir = self.inner.work_dir.read().await;
        let folder = ExistingGraphFolder::try_from(work_dir.into(), path)?;
        let mut active = folder.version();
        if active == version {
            #[cfg(test)]
            pause::at(Gap::ExactVersionActive).await;
            let graph = self
                .inner
                .cache
                .get_or_insert(path, self.read_active_from_disk(folder.clone()))
                .await?;
            // Otherwise a swap moved on meanwhile and `version` is now an old one.
            if graph.folder().version() == version {
                return Ok(graph);
            }
            active = graph.folder().version();
        }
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
            let active = blocking_compute(move || folder.graph_folder().root().active_version());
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

    /// Test-only: direct graph load without permission checks.
    #[cfg(test)]
    pub(crate) async fn get_graph_for_test(
        &self,
        path: &str,
    ) -> Result<GraphWithVectors, GQLError> {
        self.get_graph_unchecked(path).await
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
        let typed_graph = match graph_type {
            Some(GqlGraphType::Event) => match gwv.graph() {
                MaterializedGraph::EventGraph(g) => MaterializedGraph::EventGraph(g.clone()),
                MaterializedGraph::PersistentGraph(g) => {
                    MaterializedGraph::EventGraph(g.event_graph())
                }
            },
            Some(GqlGraphType::Persistent) => match gwv.graph() {
                MaterializedGraph::EventGraph(g) => {
                    MaterializedGraph::PersistentGraph(g.persistent_graph())
                }
                MaterializedGraph::PersistentGraph(g) => {
                    MaterializedGraph::PersistentGraph(g.clone())
                }
            },
            None => gwv.graph().clone(),
        };

        let raw = typed_graph.into_dynamic();
        let graph = match filter {
            Some(f) => apply_access_filter(raw, f).await?,
            None => raw,
        };
        let view = DynGraphWithFolder::new(gwv.folder().clone(), graph);
        Ok((view, GraphPin::new(gwv)))
    }

    /// The read a refinement of `gwv` resolved to, applying its filter if it has one, with the
    /// plugin data of `gwv`.
    async fn load_refined(
        gwv: GraphWithVectors,
        refined: MaybeCachedFilteredRead,
        graph_type: Option<GqlGraphType>,
    ) -> Result<(UnlockedGraphFolder, DynamicGraph, PluginData), GQLError> {
        let plugin_data = gwv.plugin_data().clone();
        let view = match refined {
            MaybeCachedFilteredRead::FromCache(prepared) => prepared,
            MaybeCachedFilteredRead::Filter(filter) => {
                Self::filter_loaded(gwv, graph_type, filter.as_ref())
                    .await?
                    .0
            }
        };
        let (folder, graph) = view.into_parts();
        Ok((folder, graph, plugin_data))
    }

    /// Refines a read of `loaded`, the graph at `path`, which the policy gets if it loads it again.
    async fn refine_loaded(
        &self,
        ctx: &Context<'_>,
        path: &str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        perm: GraphPermission,
        loaded: &Result<GraphWithVectors, GQLError>,
    ) -> Result<MaybeCachedFilteredRead, GQLError> {
        // A held read can start before a commit and refine after the policy cache was
        // invalidated. Cache its view under the version actually loaded, so the next
        // current read cannot reuse the old view.
        let version = if self.work_dir().has_read_hold() {
            version.or_else(|| loaded.as_ref().ok().map(|graph| graph.folder().version()))
        } else {
            version
        };
        let refining = refine(ctx, &self.auth_policy, path, version, graph_type, perm);
        match loaded {
            Ok(graph) => {
                REFINING
                    .scope((path.to_owned(), version, graph.clone()), refining)
                    .await
            }
            Err(_) => refining.await,
        }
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
        match require_at_least_read(ctx, &self.auth_policy, path) {
            Ok(perm) => {
                // Loaded before refining, so the plugin data is of the graph the view is over.
                // A load error waits for the refinement, so a caller it denies cannot tell a
                // missing graph from a hidden one.
                let loaded = self.get_graph_version(path, version).await;
                let refined = self
                    .refine_loaded(ctx, path, version, graph_type, perm, &loaded)
                    .await;
                match refined {
                    Ok(refined) => {
                        let loaded = Self::load_refined(loaded?, refined, graph_type).await?;
                        Ok(Some(loaded))
                    }
                    // Refinement denied access — hide the graph, as with any other read denial.
                    Err(GQLError::Permission(_)) => Ok(None),
                    // The read was allowed but could not be prepared, as `load_refined` reports it.
                    Err(e) => Err(e),
                }
            }
            Err(_) => Ok(None),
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
        let loaded = self.get_graph_version(path, None).await;
        let refined = self
            .refine_loaded(ctx, path, None, graph_type, perm, &loaded)
            .await?;
        let (folder, graph, _) = Self::load_refined(loaded?, refined, graph_type).await?;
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
