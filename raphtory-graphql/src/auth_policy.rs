use crate::{
    graph::{GraphWithVectors, PluginData, WeakGraphWithVectors},
    model::graph::{filtering::GraphAccessFilter, GqlGraphType},
    paths::UnlockedGraphFolder,
    rayon::{blocking_cache, CachingError},
    GQLError,
};
use async_graphql::{
    async_trait,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextExecute},
    Response,
};
use futures_util::future::BoxFuture;
use raphtory::db::{
    api::view::{DynamicGraph, IntoDynamic},
    graph::views::cached_view::CachedView,
};
use std::sync::{Arc, Mutex, MutexGuard};

/// Tells the authorization policy that the graph at one path changed. Empty without a policy.
#[derive(Clone, Default)]
pub struct MutationNotifier {
    policy: Option<Arc<dyn AuthorizationPolicy>>,
    path: Arc<str>,
}

impl MutationNotifier {
    pub fn new(policy: Option<Arc<dyn AuthorizationPolicy>>, path: &str) -> Self {
        Self {
            policy,
            path: path.into(),
        }
    }

    /// Report a write that succeeded; failed writes leave the graph unchanged.
    pub fn notify(&self) {
        if let Some(policy) = &self.policy {
            policy.on_graph_mutated(&self.path);
        }
    }
}

/// Opaque error returned by [`AuthorizationPolicy::graph_permissions`] when access is entirely
/// denied. The message is intended for logging only; callers must not surface it to end users.
#[derive(Debug)]
pub struct AuthPolicyError {
    message: String,
    /// Set when the policy allowed the read but preparing it failed.
    read: Option<GQLError>,
}

impl AuthPolicyError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            read: None,
        }
    }

    /// The policy allowed the read, but preparing it failed: its filter could not be applied, or
    /// the graph could not be loaded. Answered as `error`, exactly as if the read path had
    /// prepared it, rather than hidden like a denial.
    pub fn read_failed(error: GQLError) -> Self {
        Self {
            message: error.to_string(),
            read: Some(error),
        }
    }

    /// The read error from [`Self::read_failed`], or `self` back if this is a denial.
    pub fn into_read_error(self) -> Result<GQLError, Self> {
        match self.read {
            Some(error) => Ok(error),
            None => Err(self),
        }
    }
}

impl std::fmt::Display for AuthPolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

// async_graphql's blanket `impl<T: Display + Send + Sync + 'static> From<T> for Error` covers
// AuthPolicyError automatically via its Display impl.

/// Ordered permission levels for comparison; variants derive `Ord` directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PermissionLevel {
    /// May query graph metadata only (counts, schema), not data.
    Introspect,
    /// May read data but through a restricted filter.
    ReadRedacted,
    /// May read all graph data without restrictions.
    Read,
    /// May read and mutate the graph.
    Write,
}

/// The effective permission level a principal has on a specific graph.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum GraphPermission {
    /// May query graph metadata (counts, schema) but not read data.
    Introspect,
    /// May read graph data; optionally restricted by a row filter and/or property redaction.
    Read { filter: Option<GraphAccessFilter> },
    /// May read and mutate the graph (implies `Read` and `Introspect`, never filtered).
    Write,
}

impl GraphPermission {
    pub fn level(&self) -> PermissionLevel {
        match self {
            GraphPermission::Introspect => PermissionLevel::Introspect,
            GraphPermission::Read { filter: Some(_) } => PermissionLevel::ReadRedacted,
            GraphPermission::Read { filter: None } => PermissionLevel::Read,
            GraphPermission::Write => PermissionLevel::Write,
        }
    }

    /// Returns `true` if the permission level is `Read` or higher.
    pub fn is_at_least_read(&self) -> bool {
        self.level() >= PermissionLevel::ReadRedacted
    }

    /// Returns `true` only for `Write` permission.
    pub fn is_write(&self) -> bool {
        self.level() >= PermissionLevel::Write
    }

    /// Returns `Some(self)` if at least `Read` (filtered or not), `None` otherwise.
    /// Use with `?` to gate access and preserve the permission value for filter extraction.
    pub fn at_least_read(self) -> Option<Self> {
        self.is_at_least_read().then_some(self)
    }

    /// Returns `Some(self)` if `Write`, `None` otherwise.
    pub fn at_least_write(self) -> Option<Self> {
        self.is_write().then_some(self)
    }
}

impl PartialEq for GraphPermission {
    fn eq(&self, other: &Self) -> bool {
        self.level() == other.level()
    }
}

impl Eq for GraphPermission {}

impl PartialOrd for GraphPermission {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GraphPermission {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.level().cmp(&other.level())
    }
}

/// The effective permission level a principal has on a namespace.
/// Variants are ordered lowest to highest so that `PartialOrd`/`Ord` reflect the hierarchy.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NamespacePermission {
    /// Namespace is listable; graphs and child namespaces are visible.
    Read,
    /// All descendants are writable; `newGraph` is allowed.
    Write,
}

/// A loaded and filtered graph with its folder; what the authorization policy caches.
#[derive(Clone)]
pub struct DynGraphWithFolder {
    folder: UnlockedGraphFolder,
    graph: DynamicGraph,
}

impl DynGraphWithFolder {
    pub(crate) fn new(folder: UnlockedGraphFolder, graph: DynamicGraph) -> Self {
        Self { folder, graph }
    }

    pub(crate) fn into_parts(self) -> (UnlockedGraphFolder, DynamicGraph) {
        (self.folder, self.graph)
    }

    /// Build a [`CachedView`] of this graph on the caching pool, giving up with `Ok(None)` once
    /// `cancel` returns true, including while still queued behind other caching. See
    /// [`CachedView::new_with_cancel`].
    pub async fn into_cached_view_with_cancel(
        self,
        cancel: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Option<Self>, CachingError> {
        let Self { folder, graph } = self;
        let cached = blocking_cache(move || {
            CachedView::new_with_cancel(graph, cancel).map(IntoDynamic::into_dynamic)
        })
        .await?;
        Ok(cached.map(|graph| Self { folder, graph }))
    }
}

/// Stops the graph cache evicting a graph while held.
#[derive(Clone)]
pub struct GraphPin(GraphWithVectors); // holds GraphWithVectors without exposing it

impl GraphPin {
    pub(crate) fn new(graph: GraphWithVectors) -> Self {
        let _ = REQUEST_PINS.try_with(|pins| lock(pins).push(graph.downgrade()));
        Self(graph)
    }

    pub(crate) fn plugin_data(&self) -> &PluginData {
        self.0.plugin_data()
    }

    /// The pins the running request still holds, for a job it starts to hold until it is done:
    /// a cancelled request drops its own pins, but not the jobs it already started.
    pub(crate) fn held_by_request() -> Vec<GraphPin> {
        REQUEST_PINS
            .try_with(|pins| {
                let mut held = Vec::new();
                lock(pins).retain(|pin| match pin.upgrade() {
                    Some(graph) => {
                        held.push(Self(graph));
                        true
                    }
                    None => false,
                });
                held
            })
            .unwrap_or_default()
    }
}

type RequestPinList = Arc<Mutex<Vec<WeakGraphWithVectors>>>;

tokio::task_local! {
    /// Every pin the running request took, without keeping any of them held.
    static REQUEST_PINS: RequestPinList;
}

fn lock(pins: &RequestPinList) -> MutexGuard<'_, Vec<WeakGraphWithVectors>> {
    pins.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Lists the pins each request takes, see [`GraphPin::held_by_request`].
pub(crate) struct RequestPins;

impl ExtensionFactory for RequestPins {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(RequestPins)
    }
}

#[async_trait::async_trait]
impl Extension for RequestPins {
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        operation_name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        REQUEST_PINS
            .scope(RequestPinList::default(), next.run(ctx, operation_name))
            .await
    }
}

/// A filter still to be applied, or a graph from the policy's cache.
pub enum MaybeCachedFilteredRead {
    Filter(Option<GraphAccessFilter>),
    /// Read through the lazy filter until its cached view is ready.
    FromCache(DynGraphWithFolder),
}

pub trait AuthorizationPolicy: Send + Sync + 'static {
    /// Resolves the effective permission level for a principal on a graph.
    ///
    /// `Ok(None)` is a caller with no access at all, not even introspect — an ordinary answer
    /// that callers present according to what the caller is allowed to know. `Err` means the
    /// principal could not be established or the store could not be consulted: a server-side
    /// fault, which callers must still fail closed on but should report as a fault rather than
    /// record as a denial. The two are separated because a fault logged as "access denied"
    /// points whoever debugs it at the permissions store instead of the server.
    ///
    /// `Err` is expected to be request-scoped — a principal that cannot be established, a store
    /// that cannot be read — rather than specific to `path`. Listings propagate it and fail
    /// whole rather than returning a silently shortened list, so an implementation that can
    /// fail per-path should decide for itself whether such a failure is `Err` or `Ok(None)`.
    ///
    /// Admin principals (`"access": "rw"` JWT) always yield `Write`. An empty store (no roles
    /// configured) yields `Read` — fail open for reads, but write still requires an explicit
    /// `Write` grant. The implementation is responsible for extracting principal identity
    /// from `ctx`.
    fn graph_permissions(
        &self,
        ctx: &async_graphql::Context<'_>,
        path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError>;

    /// Resolves the effective permission on a namespace.
    ///
    /// `Ok(None)` is a caller with no grant on this namespace, which makes it invisible to
    /// them. `Err` carries the same meaning as on [`Self::graph_permissions`]: the principal
    /// could not be established at all, which is a server-side fault rather than a caller who
    /// lacks access. The implementation is responsible for extracting principal identity
    /// from `ctx`.
    fn namespace_permissions(
        &self,
        ctx: &async_graphql::Context<'_>,
        path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError>;

    /// Optional asynchronous refinement of an already-resolved permission.
    ///
    /// Called on the read path once [`Self::graph_permissions`] has granted at least read access,
    /// and before the permission's filter is applied. Unlike `graph_permissions` this is `async`,
    /// so an implementation may perform I/O (further lookups, queries) while deciding the final
    /// permission.
    ///
    /// The default returns `perm` unchanged: policies that need no refinement — and the no-policy
    /// case — are unaffected. Returning `Err` denies the request.
    fn refine_permission<'a>(
        &'a self,
        _ctx: &'a async_graphql::Context<'_>,
        _path: &'a str,
        _graph_type: Option<GqlGraphType>,
        perm: GraphPermission,
    ) -> BoxFuture<'a, Result<MaybeCachedFilteredRead, AuthPolicyError>> {
        let filter = match perm {
            GraphPermission::Read { filter } => filter,
            _ => None,
        };
        Box::pin(std::future::ready(Ok(MaybeCachedFilteredRead::Filter(
            filter,
        ))))
    }

    /// Whether the principal has unfiltered read (`Write`, or `Read` with no filter) on the graph.
    /// Gates the metadata/count summaries that are served from stored metadata without the access
    /// filter applied. Defaults to the level reported by [`Self::graph_permissions`], and carries
    /// its `Err` so a fault is not served as "no unfiltered read".
    fn full_read(
        &self,
        ctx: &async_graphql::Context<'_>,
        path: &str,
    ) -> Result<bool, AuthPolicyError> {
        Ok(self
            .graph_permissions(ctx, path)?
            .is_some_and(|p| p.level() >= PermissionLevel::Read))
    }

    /// Called after the graph at `path` is successfully mutated, or created, replaced, moved or
    /// deleted. Default no-op.
    fn on_graph_mutated(&self, _path: &str) {}

    /// Called when the graph at `path` is evicted from memory, so the policy can drop anything
    /// that would keep it loaded. Default no-op.
    fn on_graph_evicted(&self, _path: &str) {}

    /// Called after a graph is successfully created to auto-grant `Write` for the creator's role.
    /// Returns an error if the grant cannot be persisted; the caller is responsible for rolling
    /// back the graph creation so the store and filesystem stay consistent.
    /// Default no-op — only meaningful when a policy and a role claim are present.
    fn on_graph_created(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<(), AuthPolicyError> {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod auth_policy_tests {
    use super::{AuthPolicyError, AuthorizationPolicy, GraphPermission, NamespacePermission};
    use std::collections::{HashMap, HashSet};

    /// Test-only authorization policy: every path must be configured explicitly via
    /// [`Self::with_namespace`] / [`Self::with_graph`]; anything unconfigured resolves to
    /// `Ok(None)` — no access. This is stricter than the production policy's fail-open
    /// contract — that's intentional, so a missing `with_*` call in a test surfaces as an
    /// obvious denial rather than as a silent allow.
    ///
    /// Paths registered via [`Self::with_fault`] return `Err` from both resolution methods,
    /// standing in for a policy that cannot answer (principal missing, store unreadable), so
    /// tests can pin how a fault differs from a denial.
    #[derive(Default)]
    pub(crate) struct FakePolicy {
        namespaces: HashMap<String, NamespacePermission>,
        graphs: HashMap<String, GraphPermission>,
        faults: HashSet<String>,
    }

    #[allow(dead_code)]
    impl FakePolicy {
        pub(crate) fn with_namespace(mut self, path: &str, perm: NamespacePermission) -> Self {
            self.namespaces.insert(path.to_string(), perm);
            self
        }
        pub(crate) fn with_graph(mut self, path: &str, perm: GraphPermission) -> Self {
            self.graphs.insert(path.to_string(), perm);
            self
        }
        pub(crate) fn with_fault(mut self, path: &str) -> Self {
            self.faults.insert(path.to_string());
            self
        }
        fn check_fault(&self, path: &str) -> Result<(), AuthPolicyError> {
            if self.faults.contains(path) {
                Err(AuthPolicyError::new(format!(
                    "test fault resolving '{path}'"
                )))
            } else {
                Ok(())
            }
        }
    }

    impl AuthorizationPolicy for FakePolicy {
        fn graph_permissions(
            &self,
            _ctx: &async_graphql::Context<'_>,
            path: &str,
        ) -> Result<Option<GraphPermission>, AuthPolicyError> {
            self.check_fault(path)?;
            Ok(self.graphs.get(path).cloned())
        }
        fn namespace_permissions(
            &self,
            _ctx: &async_graphql::Context<'_>,
            path: &str,
        ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
            self.check_fault(path)?;
            Ok(self.namespaces.get(path).cloned())
        }
    }
}
