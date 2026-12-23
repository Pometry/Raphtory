// The resolvers answer with `GQLError`, which is large but deliberately not boxed.
#![allow(clippy::result_large_err)]

use crate::{
    auth::{EmbeddingApiKey, Roles},
    auth_policy::AuthorizationPolicy,
    data::Data,
    model::graph::{
        collection::GqlCollection,
        graph::GqlGraph,
        meta_graph::MetaGraph,
        mutable_graph::{GqlMutableGraph, MutationContext},
        namespace::{is_namespace_visible, Namespace},
        namespaced_item::NamespacedItem,
        node_id::GqlNodeId,
        GqlGraphType,
    },
    paths::{ExistingGraphFolder, ValidGraphPaths},
    permissions::{parent_namespace, require_graph_write, require_namespace_write},
    publication::{Create, Publisher},
    rayon::{blocking_compute, blocking_flush},
    url_encode::url_encode_graph,
    GQLError,
};
use async_graphql::{
    dynamic::{Schema, SchemaBuilder},
    Context,
};
use dynamic_graphql::{
    internal::{Register, Registry, TypeName},
    App, ExpandObject, ExpandObjectFields, Mutation, MutationFields, MutationRoot, OneOfInput,
    ResolvedObject, ResolvedObjectFields, Result, Upload,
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
    prelude::*,
    version,
};
use std::sync::Arc;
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
    ) -> Result<Option<GqlGraph>, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        // Ok(None) = permission denied (hides existence/access level); Err = load failed.
        let Some((folder, graph, plugin_data)) = data
            .get_graph_with_read_permission(ctx, path, graph_type)
            .await?
        else {
            return Ok(None);
        };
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
        let folder = ExistingGraphFolder::try_from(work_dir, &path)?;
        Ok(Some(MetaGraph::new(folder)))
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
    /// (the format `Graph.serialise()` writes).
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

#[derive(ExpandObject)]
struct GraphUpdates(QueryRoot);

#[ExpandObjectFields]
impl GraphUpdates {
    /// Returns a mutable handle to the graph at `path` for adding updates.
    /// Requires write permission; fails if the graph does not exist.
    pub async fn update_graph<'a>(
        ctx: &Context<'a>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: String,
    ) -> Result<GqlMutableGraph, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let graph = data.get_graph_with_write_permission(ctx, &path).await?;
        let context = MutationContext::new(data.mutation_notifier(&path), EmbeddingApiKey::of(ctx));
        Ok(GqlMutableGraph::new(graph, context))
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
        if let Some(owner) = ctx.data_opt::<Publisher>() {
            owner.create(ctx, &path, Create::Empty(graph_type)).await?;
            return Ok(true);
        }
        let overwrite = false;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(&path).await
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
        data.delete_graph(&path).await?;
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

        // same path: nothing to do
        if path != new_path {
            let dst_ns = parent_namespace(new_path);
            require_namespace_write(ctx, &data.auth_policy, dst_ns, new_path, "create")?;
            let granted = || auto_grant_on_create(ctx, &data.auth_policy, new_path);
            data.move_graph(path, new_path, overwrite.unwrap_or(false), granted)
                .await?;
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
        data.insert_copy(graph, new_path, overwrite).await?;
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
        if let Some(owner) = ctx.data_opt::<Publisher>() {
            if overwrite {
                return Err(GQLError::Publication("Overwrite is disabled".into()));
            }
            owner
                .create(ctx, &path, Create::Upload(graph.value(ctx)?.content))
                .await?;
            return Ok(path);
        }
        let in_file = graph.value(ctx)?.content;
        let work_dir = if overwrite {
            data.write_work_dir_replacing(&path).await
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
        if let Some(owner) = ctx.data_opt::<Publisher>() {
            owner.create(ctx, path, Create::Namespace).await?;
        } else {
            data.create_namespace(path).await?;
        }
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

        // Graphs still cached are released with the lock let go, as a query reading one may
        // need the lock to finish.
        let mut holds = Vec::new();
        let (namespace, descendants) = loop {
            let namespace =
                Namespace::try_new(data.work_dir().write().await.into(), path.to_string())?;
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
                    }
                }
            }
            let cached: Vec<String> = descendants
                .iter()
                .filter_map(|item| match item {
                    NamespacedItem::MetaGraph(g) if data.is_cached(g.local_path()) => {
                        Some(g.local_path().to_string())
                    }
                    _ => None,
                })
                .collect();
            if cached.is_empty() {
                break (namespace, descendants);
            }
            drop((namespace, descendants));
            for graph in cached {
                // Queries may not reload it, or this could go round forever.
                holds.push(data.hold_reloads(&graph));
                data.release_graph(&graph).await;
            }
        };
        drop(holds);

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
        let view = parent_graph.subgraph(nodes);
        // Kept, it would be waited for when the parent is the graph replaced.
        drop(parent_graph);
        data.insert_copy(view, &new_path, overwrite).await?;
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
            .get_graph_with_write_permission(ctx, &graph_path)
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

/// Standalone compatibility fields that mutate graph data directly. Register
/// these together so a publisher only exposes immutable graph views, including
/// when clients reach them through a fragment or a derived view.
#[derive(App)]
struct DirectGraphMutations(
    GraphUpdates,
    graph::graph::GraphExport<'static>,
    #[cfg(feature = "vectors")] graph::vectorised_graph::VectorWrites<'static>,
    #[cfg(feature = "vectors")] graph::vectorised_graph::IndexWrites<'static>,
);

#[derive(App)]
pub struct App(PublishedApp, DirectGraphMutations);

#[derive(App)]
struct PublishedApp(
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
        Self::registry::<Self>(plugins).create_schema()
    }

    pub(crate) fn create_published_schema(
        plugins: impl IntoIterator<Item: AsRef<dyn RegisterPlugin>>,
    ) -> SchemaBuilder {
        Self::registry::<PublishedApp>(plugins).create_schema()
    }

    /// As [`Self::create_schema_with_plugins`], with no mutation root.
    pub fn create_query_schema_with_plugins(
        plugins: impl IntoIterator<Item: AsRef<dyn RegisterPlugin>>,
    ) -> SchemaBuilder {
        let schema = Schema::build(QueryRoot::get_type_name().as_ref(), None, None);
        Self::registry::<PublishedApp>(plugins).apply_into_schema_builder(schema)
    }

    fn registry<A: Register + 'static>(
        plugins: impl IntoIterator<Item: AsRef<dyn RegisterPlugin>>,
    ) -> Registry {
        let mut registry = Registry::new();
        registry = registry.register::<A>();
        for plugin in plugins {
            registry = plugin.as_ref().register(registry);
        }
        registry
    }
}
