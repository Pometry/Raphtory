// The resolvers answer with `GQLError`, which is large but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    auth::Roles,
    auth_policy::AuthorizationPolicy,
    data::{Data, GraphWrite},
    model::{
        graph::{
            collection::GqlCollection,
            graph::GqlGraph,
            meta_graph::MetaGraph,
            mutable_graph::GqlMutableGraph,
            namespace::{is_namespace_visible, Namespace},
            namespaced_item::NamespacedItem,
            node_id::GqlNodeId,
            GqlGraphType,
        },
        stage::GqlStagedGraph,
    },
    paths::{ExistingGraphFolder, ValidGraphPaths, ValidWriteableGraphFolder},
    permissions::{parent_namespace, require_graph_write, require_namespace_write},
    rayon::{blocking_compute, blocking_flush},
    url_encode::{url_decode_graph_at, url_encode_graph},
    versions::{self, VersionsExtension},
    GQLError,
};
use async_graphql::{dynamic::SchemaBuilder, Context};
use dynamic_graphql::{
    internal::Registry, App, Mutation, MutationFields, MutationRoot, OneOfInput, ResolvedObject,
    ResolvedObjectFields, Result, Upload,
};
use itertools::Itertools;
use raphtory::{
    db::{
        api::{
            storage::storage::{Extension, PersistenceStrategy},
            view::MaterializedGraph,
        },
        graph::views::deletion_graph::PersistentGraph,
    },
    errors::GraphError,
    prelude::*,
    version,
};
use raphtory_api::core::entities::properties::prop::PropType;
use std::{collections::HashMap, sync::Arc};
use tracing::{error, warn};

#[cfg(feature = "vectors")]
pub use crate::model::graph::vectorised_graph::VectorQuery;
use crate::{model::plugins::Plugins, plugin::schema::RegisterPlugin};

use crate::paths::PathValidationError;
pub use algorithms::GqlAlgorithms;

pub(crate) mod algorithms;
pub mod graph;
pub mod plugins;
pub(crate) mod schema;
pub(crate) mod sorting;
pub mod stage;

pub(crate) fn parse_json_schema(
    json: Option<&str>,
) -> Result<Option<HashMap<String, PropType>>, GraphError> {
    let json = match json {
        None | Some("") => return Ok(None),
        Some(s) => s,
    };
    let map: HashMap<String, String> =
        serde_json::from_str(json).map_err(|e| GraphError::InvalidProperty {
            reason: format!("Invalid JSON schema: {e}"),
        })?;
    map.into_iter()
        .map(|(col, type_str)| {
            let prop_type =
                type_str
                    .parse::<PropType>()
                    .map_err(|e| GraphError::InvalidProperty {
                        reason: format!("Column '{col}': {e}"),
                    })?;
            Ok((col, prop_type))
        })
        .collect::<Result<HashMap<_, _>, _>>()
        .map(Some)
}

/// Auto-grants Write on `path` for the creator's role after a graph is created.
/// Returns an error if the grant fails so the caller can roll back the graph.
/// No-op when there is no active auth policy; identity checks are delegated to the policy.
fn auto_grant_on_create(
    ctx: &Context<'_>,
    policy: &Option<Arc<dyn AuthorizationPolicy>>,
    path: &str,
) -> Result<(), GQLError> {
    if let Some(policy) = policy {
        policy.on_graph_created(ctx, path)?;
    }
    Ok(())
}

#[derive(ResolvedObject)]
#[graphql(root)]
pub struct QueryRoot;

/// Document template for vectorisation. Set exactly one of `enabled` or `custom`.
#[derive(OneOfInput, Clone, Debug)]
pub enum Template {
    /// `true` uses the built-in template; `false` makes no documents for this entity kind.
    Enabled(bool),
    /// A custom template in minijinja (Jinja2-style) syntax.
    Custom(String),
}

#[cfg_attr(not(feature = "vectors"), allow(dead_code))]
fn resolve(template: Option<Template>, default: &str) -> Option<String> {
    match template? {
        Template::Enabled(false) => None,
        Template::Enabled(true) => Some(default.to_owned()),
        Template::Custom(template) => Some(template),
    }
}

#[ResolvedObjectFields]
impl QueryRoot {
    /// Returns a fixed greeting; useful as a connectivity check.
    pub async fn hello() -> &'static str {
        "Hello world from raphtory-graphql"
    }

    /// Returns the graph at `path`. Null if the caller has no permission to read it;
    /// fails with an error if no graph exists at `path`.
    pub async fn graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace \
                    (e.g. `\"master\"` or `\"team/project/graph\"`).")]
        path: &str,
        #[graphql(
            desc = "Optional override for graph semantics — `EVENT` treats every update \
                    as a point-in-time event, `PERSISTENT` carries values forward until \
                    overwritten or deleted. Defaults to the stored graph's native type."
        )]
        graph_type: Option<GqlGraphType>,
        #[graphql(
            desc = "Read exactly this folder version. Every version on disk can be read; for a \
                    writable graph only its active version. `extensions.versions` reports the \
                    newest version read per path, which may be a higher live version that \
                    cannot be pinned."
        )]
        version: Option<u32>,
        #[graphql(
            desc = "Read at least this version; VERSION_BEHIND if this server holds an older one."
        )]
        min_version: Option<u64>,
    ) -> Result<Option<GqlGraph>, GQLError> {
        if let (Some(version), Some(min)) = (version, min_version) {
            if u64::from(version) < min {
                return Err(GQLError::VersionConflict { version, min });
            }
        }
        let data = ctx.data_unchecked::<Data>();
        // Ok(None) = permission denied (hides existence/access level); Err = load failed.
        let Some((folder, graph)) = data
            .get_graph_with_read_permission(ctx, path, graph_type, version)
            .await?
        else {
            return Ok(None);
        };
        if let Some(min) = min_version {
            // Unversioned, the active version is what was served; versioned, look it up.
            let active = match version {
                None => folder.version(),
                Some(_) => data.served_active(&folder).await?,
            };
            let active = data
                .live_version(path)
                .map_or(active.into(), |live| live.max(active.into()));
            if active < min {
                return Err(GQLError::VersionBehind {
                    graph: path.into(),
                    active,
                    min,
                });
            }
        }
        let plugin_data = data.plugin_data(path, version).await?;
        Ok(Some(
            GqlGraph::new(folder, graph).with_plugin_data(plugin_data),
        ))
    }

    /// Returns lightweight metadata for a graph (node/edge counts, timestamps) without loading it.
    /// Requires at least INTROSPECT permission.
    pub async fn graph_metadata<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: String,
    ) -> Result<Option<MetaGraph>, GQLError> {
        let data = ctx.data_unchecked::<Data>();

        if let Some(policy) = &data.auth_policy {
            match policy.graph_permissions(ctx, &path) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    // Logged as `None` when the claims are absent rather than as an empty
                    // list, which would read as "denied, caller had no roles".
                    warn!(
                        roles = ?Roles::from_context(ctx).ok().map(Roles::as_slice),
                        graph = path.as_str(),
                        "Access denied by auth policy"
                    );
                    return Ok(None);
                }
                Err(e) => {
                    error!(
                        graph = path.as_str(),
                        error = %e,
                        "Authorization policy could not resolve graph permissions"
                    );
                    return Ok(None);
                }
            }
        }

        let work_dir = data.work_dir().read().await.into();
        let folder = ExistingGraphFolder::try_from(work_dir, &path)?.served()?;
        Ok(Some(MetaGraph::new(folder)))
    }

    /// Returns a mutable handle to the graph at `path` for adding updates.
    /// Requires write permission; fails if the graph does not exist.
    pub async fn update_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: String,
    ) -> Result<GqlMutableGraph, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let graph = data
            .get_graph_with_write_permission(ctx, &path, GraphWrite::Update)
            .await?;
        Ok(GqlMutableGraph::new(graph, data.mutation_notifier(&path)))
    }

    /// Returns every namespace under the root, searched recursively, that the
    /// caller may see.
    pub async fn namespaces<'a>(ctx: &Context<'a>) -> Result<GqlCollection<Namespace>, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let root = Namespace::root(data.work_dir().read().await.into());
        let all: Vec<Namespace> = blocking_compute(move || {
            root.self_and_all_children()
                .filter_map(|child| match child {
                    NamespacedItem::Namespace(item) => Some(item),
                    NamespacedItem::MetaGraph(_) => None,
                })
                .sorted()
                .collect()
        })
        .await?;
        // Filter to namespaces the caller may see. A policy that cannot answer fails the
        // listing rather than shortening it: an omitted entry is indistinguishable from one
        // the caller simply has no grant on.
        let mut visible = Vec::new();
        for n in all {
            if is_namespace_visible(ctx, &data.auth_policy, &n.relative_path())? {
                visible.push(n);
            }
        }
        Ok(GqlCollection::new(visible.into()))
    }

    /// Returns the namespace at `path`. Fails with an error if it does not exist
    /// or the caller may not see it.
    pub async fn namespace<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Namespace path relative to the root namespace.")] path: String,
    ) -> Result<Namespace, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        if is_namespace_visible(ctx, &data.auth_policy, &path)? {
            Ok(Namespace::try_new(
                data.work_dir().read().await.into(),
                path.clone(),
            )?)
        } else {
            Err(PathValidationError::NamespaceDoesNotExist(path).into())
        }
    }

    /// Returns the root namespace.
    pub async fn root<'a>(ctx: &Context<'a>) -> Namespace {
        let data = ctx.data_unchecked::<Data>();
        Namespace::root(data.work_dir().read().await.into())
    }

    /// Returns the graph at `path` as URL-safe base64 of its serialised archive
    /// (the format `Graph.serialise()` writes and `sendGraph` accepts).
    pub async fn receive_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: String,
    ) -> Result<String, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let (_, graph) = data.get_graph_requiring_read(ctx, &path, None).await?;
        let materialized = blocking_compute(move || graph.materialize()).await??;
        Ok(url_encode_graph(materialized)?)
    }

    /// Version string of the running `raphtory-graphql` server build.
    pub async fn version<'a>(_ctx: &Context<'a>) -> String {
        String::from(version())
    }
}

#[derive(MutationRoot)]
pub struct MutRoot;

#[derive(Mutation)]
pub struct Mut(MutRoot);

#[MutationFields]
impl Mut {
    /// Creates a new empty graph at `path`. Returns true on success; fails with an
    /// error if a graph already exists at `path`.
    pub async fn new_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Destination path relative to the root namespace.")] path: String,
        #[graphql(desc = "`EVENT` or `PERSISTENT` semantics for the new graph.")]
        graph_type: GqlGraphType,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let ns = parent_namespace(&path);
        require_namespace_write(ctx, &data.auth_policy, ns, &path, "create")?;
        let overwrite = false;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(&path).await?
        } else {
            data.work_dir().write().await
        };
        let folder = work_dir.validate_path_for_insert(&path, overwrite)?;
        let graph_path = folder.graph_folder();
        let graph: MaterializedGraph = if Extension::disk_storage_enabled() {
            match graph_type {
                GqlGraphType::Persistent => PersistentGraph::new_at_path(graph_path)?.into(),
                GqlGraphType::Event => Graph::new_at_path(graph_path)?.into(),
            }
        } else {
            match graph_type {
                GqlGraphType::Persistent => PersistentGraph::new().into(),
                GqlGraphType::Event => Graph::new().into(),
            }
        };

        data.insert_graph(folder, graph).await?;
        if let Err(e) = auto_grant_on_create(ctx, &data.auth_policy, &path) {
            let _ = data.delete_graph(&path).await;
            return Err(e);
        }

        Ok(true)
    }

    /// Deletes the graph at `path`. Returns true on success; fails with an error if
    /// no graph exists at `path`.
    pub async fn delete_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: String,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        require_graph_write(ctx, &data.auth_policy, &path)?;
        let src_ns = parent_namespace(&path);
        require_namespace_write(ctx, &data.auth_policy, src_ns, &path, "delete")?;
        data.delete_graph_checked(&path).await?;
        Ok(true)
    }

    /// Moves the graph at `path` to `newPath`. Returns true on success; fails with
    /// an error if no graph exists at `path`, or if a graph exists at `newPath`
    /// and `overwrite` is not true.
    pub async fn move_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Current graph path relative to the root namespace.")] path: &str,
        #[graphql(desc = "Destination path relative to the root namespace.")] new_path: &str,
        #[graphql(
            desc = "If true, allow replacing an existing graph at `newPath`; defaults to false."
        )]
        overwrite: Option<bool>,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        // src: require WRITE on graph (moving = deleting source)
        require_graph_write(ctx, &data.auth_policy, path)?;
        // src: require WRITE on parent namespace (removing graph from namespace)
        let src_ns = parent_namespace(path);
        require_namespace_write(ctx, &data.auth_policy, src_ns, path, "move")?;

        // moving with the same path should be a no-op, not delete the graph
        if path != new_path {
            // copy_graph handles dst namespace WRITE check (and src READ, which WRITE implies)
            Self::copy_graph(ctx, path, new_path, overwrite).await?;
            data.delete_graph_checked(path).await?;
        }
        Ok(true)
    }

    /// Copies the graph at `path` to `newPath`. Returns true on success; fails with
    /// an error if no graph exists at `path`, or if a graph exists at `newPath`
    /// and `overwrite` is not true.
    pub async fn copy_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Source graph path relative to the root namespace.")] path: &str,
        #[graphql(desc = "Destination path relative to the root namespace.")] new_path: &str,
        #[graphql(
            desc = "If true, allow replacing an existing graph at `newPath`; defaults to false."
        )]
        overwrite: Option<bool>,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let dst_ns = parent_namespace(new_path);
        require_namespace_write(ctx, &data.auth_policy, dst_ns, new_path, "create")?;
        // doing this in a more efficient way is not trivial, this at least is correct
        // there are questions like, maybe the new vectorised graph have different rules
        // for the templates or if it needs to be vectorised at all
        let overwrite = overwrite.unwrap_or(false);
        let src = data.get_raw_graph_with_read_permission(ctx, path).await?;
        let graph = src.graph().clone();
        drop(src);
        let work_dir = if overwrite {
            data.write_work_dir_replacing(new_path).await?
        } else {
            data.work_dir().write().await
        };
        let folder = work_dir.validate_path_for_insert(new_path, overwrite)?;
        data.insert_graph(folder, graph).await?;
        if let Err(e) = auto_grant_on_create(ctx, &data.auth_policy, new_path) {
            let _ = data.delete_graph(new_path).await;
            return Err(e);
        }

        Ok(true)
    }

    /// Upload a graph file from a path on the client using GQL multipart uploading.
    ///
    /// Returns::
    /// name of the new graph
    pub async fn upload_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Destination path relative to the root namespace.")] path: String,
        #[graphql(desc = "Multipart upload of the serialised graph file.")] graph: Upload,
        #[graphql(desc = "If true, replace any graph already at `path`.")] overwrite: bool,
    ) -> Result<String, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let dst_ns = parent_namespace(&path);
        require_namespace_write(ctx, &data.auth_policy, dst_ns, &path, "upload")?;
        let in_file = graph.value(ctx)?.content;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(&path).await?
        } else {
            data.work_dir().write().await
        };
        let folder = work_dir.validate_path_for_insert(&path, overwrite)?;
        data.insert_graph_as_bytes(folder, in_file).await?;
        if let Err(e) = auto_grant_on_create(ctx, &data.auth_policy, &path) {
            let _ = data.delete_graph(&path).await;
            return Err(e);
        }

        Ok(path)
    }

    /// Stores a graph sent as URL-safe base64 of its serialised archive (the format
    /// `Graph.serialise()` writes and `receiveGraph` returns).
    ///
    /// Returns:: path of the new graph
    pub async fn send_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Destination path relative to the root namespace.")] path: &str,
        #[graphql(desc = "URL-safe base64 of the serialised graph archive.")] graph: String,
        #[graphql(desc = "If true, replace any graph already at `path`.")] overwrite: bool,
    ) -> Result<String, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let dst_ns = parent_namespace(path);
        require_namespace_write(ctx, &data.auth_policy, dst_ns, path, "send")?;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(path).await?
        } else {
            data.work_dir().write().await
        };
        let folder = if overwrite {
            ValidWriteableGraphFolder::try_existing_or_new(work_dir, path)?
        } else {
            ValidWriteableGraphFolder::try_new(work_dir, path)?
        };
        let args = data.inner.graph_args.clone();
        let folder_clone = folder.clone();
        let g: MaterializedGraph =
            blocking_compute(move || url_decode_graph_at(graph, folder_clone.graph_folder(), args))
                .await??;
        data.insert_graph(folder, g).await?;
        if let Err(e) = auto_grant_on_create(ctx, &data.auth_policy, path) {
            let _ = data.delete_graph(path).await;
            return Err(e);
        }
        Ok(path.to_owned())
    }

    /// Begins staging writes to the graph at `graphPath`; the returned `StagedGraph`
    /// collects loads and applies them together on `finish`. Fails with an error
    /// unless the graph is stored on disk.
    pub async fn stage<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] graph_path: String,
        #[graphql(
            desc = "When true, promotes the staged version as the active graph after the stage \
                    is complete. When false, the staged version is saved to disk as an \
                    inactive version. While a stage is in progress, other writes to the graph \
                    fail and should be retried once it finishes."
        )]
        set_active: bool,
    ) -> Result<GqlStagedGraph, GQLError> {
        GqlStagedGraph::new(ctx, graph_path, set_active).await
    }

    /// Set the active version and start serving it immediately.
    pub async fn set_active_version<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] graph_path: String,
        #[graphql(desc = "Version id to serve.")] version: u32,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        require_graph_write(ctx, &data.auth_policy, &graph_path)?;
        // a swap must not race a running stage of this graph
        let _claim = data.claim_stage(&graph_path)?;
        data.check_write(&graph_path, GraphWrite::Other)?;
        data.set_active_version(&graph_path, version).await?;
        versions::record(ctx, &graph_path, version);
        Ok(true)
    }

    /// Create an empty namespace at `path`.
    ///
    /// Creates any missing parent namespaces along the way. Requires WRITE
    /// permission on the parent namespace. Rejects paths that already host a
    /// graph or an existing namespace, and paths that fail validation.
    ///
    /// Returns:: the path of the created namespace
    pub async fn create_namespace<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Destination path relative to the root namespace.")] path: &str,
    ) -> Result<String, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let ns = parent_namespace(path);
        require_namespace_write(ctx, &data.auth_policy, ns, path, "create")?;
        data.create_namespace(path).await?;
        Ok(path.to_string())
    }

    /// Delete a namespace and all of its descendants (graphs and sub-namespaces).
    ///
    /// Requires WRITE permission on the parent namespace, on the namespace
    /// itself, and on every descendant graph and sub-namespace. Cached graphs
    /// at any deleted path are invalidated. Rejects empty and non-existent
    /// paths.
    ///
    /// Returns:: true on success
    pub async fn delete_namespace<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Path to delete relative to the root namespace.")] path: &str,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let parent_ns = parent_namespace(path);
        require_namespace_write(ctx, &data.auth_policy, parent_ns, path, "delete")?;
        require_namespace_write(ctx, &data.auth_policy, path, path, "delete")?;

        let namespace = Namespace::try_new(data.work_dir().write().await.into(), path.to_string())?;
        let ns_clone = namespace.clone();
        let descendants: Vec<NamespacedItem> =
            blocking_compute(move || ns_clone.get_all_children().collect()).await?;
        for item in &descendants {
            match item {
                NamespacedItem::Namespace(n) => {
                    require_namespace_write(
                        ctx,
                        &data.auth_policy,
                        n.relative_path(),
                        path,
                        "delete",
                    )?;
                }
                NamespacedItem::MetaGraph(g) => {
                    require_graph_write(ctx, &data.auth_policy, g.local_path())?;
                    data.check_write(g.local_path(), GraphWrite::Other)?;
                }
            }
        }

        data.delete_namespace(namespace, &descendants).await?;
        Ok(true)
    }

    /// Returns a subgraph given a set of nodes from an existing graph in the server.
    ///
    /// Returns::
    /// name of the new graph
    pub async fn create_subgraph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Source graph path relative to the root namespace.")] parent_path: &str,
        #[graphql(desc = "Node ids to include in the subgraph.")] nodes: Vec<GqlNodeId>,
        #[graphql(desc = "Destination path relative to the root namespace.")] new_path: String,
        #[graphql(desc = "If true, replace any graph already at `newPath`.")] overwrite: bool,
    ) -> Result<String, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let dst_ns = parent_namespace(&new_path);
        require_namespace_write(ctx, &data.auth_policy, dst_ns, &new_path, "create")?;
        let (_, parent_graph) = data
            .get_graph_requiring_read(ctx, parent_path, None)
            .await?;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(&new_path).await?
        } else {
            data.work_dir().write().await
        };
        let folder = work_dir.validate_path_for_insert(&new_path, overwrite)?;
        let folder_clone = folder.clone();
        let new_subgraph = blocking_compute(move || {
            let subgraph = parent_graph.subgraph(nodes);
            if Extension::disk_storage_enabled() {
                subgraph.materialize_at(folder_clone.graph_folder())
            } else {
                subgraph.materialize()
            }
        })
        .await??;
        new_subgraph.flush()?;

        data.insert_graph(folder, new_subgraph).await?;
        if let Err(e) = auto_grant_on_create(ctx, &data.auth_policy, &new_path) {
            let _ = data.delete_graph(&new_path).await;
            return Err(e);
        }
        Ok(new_path)
    }

    /// Writes any pending updates for the graph at `graphPath` to disk. Returns
    /// true on success; fails with an error otherwise.
    pub async fn flush<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] graph_path: String,
    ) -> Result<bool, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let graph = data
            .get_graph_with_write_permission(ctx, &graph_path, GraphWrite::Other)
            .await?;
        blocking_flush(move || {
            let res = graph.persist();
            if res.is_err() {
                graph.set_dirty(true);
            }
            res
        })
        .await??;
        Ok(true)
    }
}

#[derive(App)]
pub struct App(
    QueryRoot,
    MutRoot,
    #[cfg(feature = "vectors")] VectorQuery<'static>,
    Mut,
    Plugins,
);

impl App {
    pub fn create_schema_with_plugins(
        plugins: impl IntoIterator<Item: AsRef<dyn RegisterPlugin>>,
    ) -> SchemaBuilder {
        let mut registry = Registry::new();
        registry = registry.register::<Self>();
        for plugin in plugins {
            registry = plugin.as_ref().register(registry);
        }
        registry.create_schema().extension(VersionsExtension)
    }
}
