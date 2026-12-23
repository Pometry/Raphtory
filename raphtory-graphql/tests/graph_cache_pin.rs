//! A graph a query is reading stays in the graph cache until the query is done.

use async_graphql::{dynamic::Schema, Request, UploadValue, Variables};
use dynamic_graphql::{internal::Registry, ExpandObject, ExpandObjectFields};
use futures_util::future::BoxFuture;
use raphtory::{
    db::api::storage::storage::Args,
    prelude::{AdditionOps, Graph, GraphViewOps, StableEncode, NO_PROPS},
};
use raphtory_api::core::storage::graph_folder::GraphFolder;
use raphtory_graphql::{
    auth::Access,
    auth_policy::{
        AuthPolicyError, AuthorizationPolicy, DynGraphWithFolder, GraphPermission,
        MaybeCachedFilteredRead, NamespacePermission,
    },
    config::app_config::AppConfigBuilder,
    data::Data,
    model::graph::{graph::GqlGraph, mutable_graph::GqlMutableGraph, GqlGraphType},
    plugin::schema::RegisterPlugin,
    rayon::blocking_compute,
    server::GraphServer,
};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::Duration,
};
use tokio::{runtime::Handle, sync::Semaphore, task::JoinSet};

/// Holds a query open at its `hold` field until the test releases it.
#[derive(Clone)]
struct Gate {
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
        }
    }
}

#[derive(ExpandObject)]
struct Hold<'a>(&'a GqlGraph);

#[ExpandObjectFields]
impl Hold<'_> {
    /// Waits for the test to release it, then counts the nodes of the view it was resolved on.
    async fn hold(&self, ctx: &async_graphql::Context<'_>) -> usize {
        wait_at(ctx).await;
        self.0.graph().count_nodes()
    }

    /// Waits for the test to release it, then resolves the rest of the query on the same view.
    async fn held(&self, ctx: &async_graphql::Context<'_>) -> GqlGraph {
        wait_at(ctx).await;
        self.0.clone()
    }

    /// Like `hold`, but waits in a compute job that has only the view, as the jobs of nodes and
    /// edges do.
    async fn job(&self, ctx: &async_graphql::Context<'_>) -> usize {
        let gate = ctx.data_unchecked::<Gate>().clone();
        let graph = self.0.graph().clone();
        let runtime = Handle::current();
        blocking_compute(move || {
            gate.entered.add_permits(1);
            runtime.block_on(gate.release.acquire()).unwrap().forget();
            graph.count_nodes()
        })
        .await
        .unwrap()
    }

    /// How many times `bump` was called before on views of the same served graph.
    async fn bump(&self) -> usize {
        self.0
            .plugin_data()
            .get_or_init(|| AtomicUsize::new(0))
            .fetch_add(1, Ordering::SeqCst)
    }
}

#[derive(ExpandObject)]
struct HoldUpdate<'a>(&'a GqlMutableGraph);

#[ExpandObjectFields]
impl HoldUpdate<'_> {
    /// Waits for the test to release it, before the update has written anything.
    async fn hold(&self, ctx: &async_graphql::Context<'_>) -> bool {
        wait_at(ctx).await;
        true
    }
}

async fn wait_at(ctx: &async_graphql::Context<'_>) {
    let gate = ctx.data_unchecked::<Gate>();
    gate.entered.add_permits(1);
    gate.release.acquire().await.unwrap().forget();
}

#[derive(Clone)]
struct HoldPlugin;

impl RegisterPlugin for HoldPlugin {
    fn register(&self, registry: Registry) -> Registry {
        registry.register::<Hold>().register::<HoldUpdate>()
    }
}

/// A server that caches one graph at a time.
fn serve(work_dir: &Path, gate: &Gate) -> (Data, Arc<Schema>) {
    serve_caching(work_dir, gate, 1)
}

fn serve_caching(work_dir: &Path, gate: &Gate, cache_capacity: u64) -> (Data, Arc<Schema>) {
    let config = AppConfigBuilder::new()
        .with_cache_capacity(cache_capacity)
        .build();
    let server = GraphServer::new(work_dir.to_path_buf(), Some(config), Args::default())
        .unwrap()
        .with_schema_data(gate.clone())
        .with_schema_plugin(HoldPlugin);
    let data = server.data().clone();
    (data, Arc::new(server.build_schema(None).unwrap()))
}

async fn run(schema: Arc<Schema>, query: String) -> Value {
    let res = schema.execute(Request::new(query).data(Access::Rw)).await;
    assert_eq!(res.errors, []);
    res.data.into_json().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_keeps_its_graph_cached_until_it_is_done() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    {
        let (_, schema) = serve_caching(work_dir.path(), &gate, 2);
        for g in ["g1", "g2"] {
            run(
                schema.clone(),
                format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
            )
            .await;
            run(
                schema.clone(),
                format!(r#"{{ updateGraph(path: "{g}") {{ addNode(time: 1, name: "a") {{ success }} }} }}"#),
            )
            .await;
        }
    } // dropping the server flushes both graphs, so the next one loads them clean

    let (data, schema) = serve(work_dir.path(), &gate);
    let held = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();

    run(
        schema.clone(),
        r#"{ graph(path: "g2") { countNodes } }"#.to_string(),
    )
    .await;
    assert!(
        data.get_cached_graph("g1").await.is_some(),
        "g1 was evicted while a query was reading it"
    );
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { addNode(time: 2, name: "late") { success } } }"#.to_string(),
    )
    .await;

    gate.release.add_permits(1);
    let held = tokio::time::timeout(Duration::from_secs(20), held)
        .await
        .expect("the held query finishes once released")
        .unwrap();
    // one copy of g1: the write made while the query was held is visible to it
    assert_eq!(held, json!({ "graph": { "hold": 2 } }));
}

#[tokio::test(flavor = "multi_thread")]
async fn creating_a_subgraph_over_its_parent_returns() {
    let work_dir = tempfile::tempdir().unwrap();
    let (_, schema) = serve(work_dir.path(), &Gate::default());
    run(
        schema.clone(),
        r#"mutation { newGraph(path: "g1", graphType: EVENT) }"#.to_string(),
    )
    .await;
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { addEdge(time: 1, src: "a", dst: "b") { success } } }"#
            .to_string(),
    )
    .await;

    let replaced = tokio::time::timeout(
        Duration::from_secs(20),
        run(
            schema.clone(),
            r#"mutation { createSubgraph(parentPath: "g1", nodes: ["a"], newPath: "g1", overwrite: true) }"#.to_string(),
        ),
    )
    .await
    .expect("replacing the parent does not wait on its own view of the parent");
    assert_eq!(replaced, json!({ "createSubgraph": "g1" }));
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_graph_waits_for_the_queries_reading_it() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (_, schema) = serve(work_dir.path(), &gate);
    run(
        schema.clone(),
        r#"mutation { newGraph(path: "g1", graphType: EVENT) }"#.to_string(),
    )
    .await;
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { addNode(time: 1, name: "a") { success } } }"#.to_string(),
    )
    .await;

    let held = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    let mut deleted = tokio::spawn(run(
        schema.clone(),
        r#"mutation { deleteGraph(path: "g1") }"#.to_string(),
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut deleted)
            .await
            .is_err(),
        "the delete finished while a query was still reading the graph"
    );

    gate.release.add_permits(1);
    assert_eq!(held.await.unwrap(), json!({ "graph": { "hold": 1 } }));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(20), deleted)
            .await
            .expect("the delete finishes once the query is done")
            .unwrap(),
        json!({ "deleteGraph": true })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn crossed_subgraph_replacements_both_return() {
    let work_dir = tempfile::tempdir().unwrap();
    let (_, schema) = serve(work_dir.path(), &Gate::default());
    for g in ["g1", "g2"] {
        run(
            schema.clone(),
            format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
        )
        .await;
        run(
            schema.clone(),
            format!(
                r#"{{ updateGraph(path: "{g}") {{ addNode(time: 1, name: "a") {{ success }} }} }}"#
            ),
        )
        .await;
    }
    let replace = |parent: &str, new: &str| {
        run(
            schema.clone(),
            format!(
                r#"mutation {{ createSubgraph(parentPath: "{parent}", nodes: ["a"], newPath: "{new}", overwrite: true) }}"#
            ),
        )
    };

    for _ in 0..20 {
        let both = async { tokio::join!(replace("g1", "g2"), replace("g2", "g1")) };
        tokio::time::timeout(Duration::from_secs(20), both)
            .await
            .expect("each replacement waits only for the graph it replaces");
    }
}

/// Grants read on every graph, then denies it when the read is refined.
struct DenyOnRefine;

impl AuthorizationPolicy for DenyOnRefine {
    fn graph_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError> {
        Ok(Some(GraphPermission::Read { filter: None }))
    }

    fn namespace_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
        Ok(Some(NamespacePermission::Read))
    }

    fn refine_permission<'a>(
        &'a self,
        _ctx: &'a async_graphql::Context<'_>,
        _path: &'a str,
        _version: Option<u32>,
        _graph_type: Option<GqlGraphType>,
        _perm: GraphPermission,
    ) -> BoxFuture<'a, Result<MaybeCachedFilteredRead, AuthPolicyError>> {
        Box::pin(std::future::ready(Err(AuthPolicyError::new("denied"))))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_read_does_not_tell_a_missing_graph_from_a_hidden_one() {
    let work_dir = tempfile::tempdir().unwrap();
    {
        let (_, schema) = serve(work_dir.path(), &Gate::default());
        run(
            schema,
            r#"mutation { newGraph(path: "g1", graphType: EVENT) }"#.to_string(),
        )
        .await;
    }
    let config = AppConfigBuilder::new().build();
    let schema = GraphServer::new(work_dir.path().to_path_buf(), Some(config), Args::default())
        .unwrap()
        .with_auth_policy(Arc::new(DenyOnRefine))
        .build_schema(None)
        .unwrap();
    let mut receive_errors = vec![];
    for path in ["g1", "missing"] {
        let res = schema
            .execute(Request::new(format!(
                r#"{{ graph(path: "{path}") {{ countNodes }} }}"#
            )))
            .await;
        assert_eq!(res.errors, [], "{path}");
        assert_eq!(
            res.data.into_json().unwrap(),
            json!({ "graph": null }),
            "{path}"
        );
        let res = schema
            .execute(Request::new(format!(
                r#"{{ receiveGraph(path: "{path}") }}"#
            )))
            .await;
        receive_errors.push(res.errors[0].message.replace(path, "<path>"));
    }
    assert_eq!(receive_errors[0], receive_errors[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_reloading_a_graph_being_deleted_does_not_deadlock_the_delete() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    {
        let (_, schema) = serve_caching(work_dir.path(), &gate, 2);
        for g in ["g1", "g2"] {
            run(
                schema.clone(),
                format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
            )
            .await;
        }
    } // dropping the server flushes both graphs, so the next one loads them clean

    let (_, schema) = serve(work_dir.path(), &gate);
    let first = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    let deleted = tokio::spawn(run(
        schema.clone(),
        r#"mutation { deleteGraph(path: "g1") }"#.to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    // waits for the delete to drop g1 from the cache, then loads it again and reads it
    let reloaded = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { held { exportTo(path: "g2") } } }"#.to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;

    gate.release.add_permits(1);
    first.await.unwrap();
    gate.entered.acquire().await.unwrap().forget();
    // the delete now holds or waits for the work dir lock, which loading g2 needs
    gate.release.add_permits(1);
    let both = async { tokio::join!(reloaded, deleted) };
    let (reloaded, deleted) = tokio::time::timeout(Duration::from_secs(20), both)
        .await
        .expect("the delete waits for the reloading query outside the work dir lock");
    assert_eq!(
        reloaded.unwrap(),
        json!({ "graph": { "held": { "exportTo": true } } })
    );
    assert_eq!(deleted.unwrap(), json!({ "deleteGraph": true }));
}

/// A server with g1 holding one node at t=1.
async fn serve_g1(work_dir: &Path) -> Arc<Schema> {
    let (_, schema) = serve(work_dir, &Gate::default());
    run(
        schema.clone(),
        r#"mutation { newGraph(path: "g1", graphType: EVENT) }"#.to_string(),
    )
    .await;
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { addNode(time: 1, name: "a") { success } } }"#.to_string(),
    )
    .await;
    schema
}

#[tokio::test(flavor = "multi_thread")]
async fn a_graph_window_shares_the_plugin_data_of_its_graph() {
    let work_dir = tempfile::tempdir().unwrap();
    let schema = serve_g1(work_dir.path()).await;
    let res = run(
        schema,
        r#"{ graph(path: "g1") { bump rolling(window: {epoch: 10}) { list { bump } } } }"#
            .to_string(),
    )
    .await;
    let bumps = [
        &res["graph"]["bump"],
        &res["graph"]["rolling"]["list"][0]["bump"],
    ];
    // the two fields resolve in either order, but count on one shared value
    assert_eq!(
        bumps.map(|b| b.as_u64().unwrap()).iter().sum::<u64>(),
        1,
        "{res}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_graph_of_an_update_shares_the_plugin_data_of_its_graph() {
    let work_dir = tempfile::tempdir().unwrap();
    let schema = serve_g1(work_dir.path()).await;
    run(
        schema.clone(),
        r#"{ graph(path: "g1") { bump } }"#.to_string(),
    )
    .await;
    assert_eq!(
        run(
            schema,
            r#"{ updateGraph(path: "g1") { graph { bump } } }"#.to_string()
        )
        .await,
        json!({ "updateGraph": { "graph": { "bump": 1 } } })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_query_keeps_its_graph_cached_until_its_jobs_are_done() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    {
        let (_, schema) = serve_caching(work_dir.path(), &gate, 2);
        for g in ["g1", "g2"] {
            run(
                schema.clone(),
                format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
            )
            .await;
        }
    } // dropping the server flushes both graphs, so the next one loads them clean

    let (data, schema) = serve(work_dir.path(), &gate);
    let cancelled = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { job } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());

    run(
        schema.clone(),
        r#"{ graph(path: "g2") { countNodes } }"#.to_string(),
    )
    .await;
    assert!(
        data.get_cached_graph("g1").await.is_some(),
        "g1 was evicted while the job of a cancelled query was reading it"
    );
    gate.release.add_permits(1);
}

/// A server that caches one graph at a time, over clean copies of g1 and g2 with one node each.
async fn serve_two_clean_graphs(work_dir: &Path, gate: &Gate) -> (Data, Arc<Schema>) {
    {
        // Room for both graphs: evicting one would save it in the background, and that save
        // could still be writing to its folder once the next server is using it.
        let (_, schema) = serve_caching(work_dir, gate, 2);
        for g in ["g1", "g2"] {
            run(
                schema.clone(),
                format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
            )
            .await;
            run(
                schema.clone(),
                format!(r#"{{ updateGraph(path: "{g}") {{ addNode(time: 1, name: "a") {{ success }} }} }}"#),
            )
            .await;
        }
    } // dropping the server flushes both graphs, so the next one loads them clean
    serve(work_dir, gate)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_graph_no_query_is_reading_is_evicted() {
    let work_dir = tempfile::tempdir().unwrap();
    let (data, schema) = serve_two_clean_graphs(work_dir.path(), &Gate::default()).await;
    run(
        schema.clone(),
        r#"{ graph(path: "g1") { window(start: 0, end: 5) { nodes { list { name } } } } }"#
            .to_string(),
    )
    .await;
    assert!(data.get_cached_graph("g1").await.is_some());

    run(
        schema.clone(),
        r#"{ graph(path: "g2") { countNodes } }"#.to_string(),
    )
    .await;
    assert!(
        data.get_cached_graph("g1").await.is_none(),
        "g1 stayed cached with no query reading it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_keeps_its_graph_cached_before_it_writes() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (data, schema) = serve_two_clean_graphs(work_dir.path(), &gate).await;
    let held = tokio::spawn(run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();

    run(
        schema.clone(),
        r#"{ graph(path: "g2") { countNodes } }"#.to_string(),
    )
    .await;
    assert!(
        data.get_cached_graph("g1").await.is_some(),
        "g1 was evicted while an update held it"
    );
    gate.release.add_permits(1);
    held.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_shares_nothing_with_its_source() {
    let work_dir = tempfile::tempdir().unwrap();
    let config = AppConfigBuilder::new().build();
    let schema = GraphServer::new(work_dir.path().to_path_buf(), Some(config), Args::default())
        .unwrap()
        .build_schema(None)
        .unwrap();
    let schema = Arc::new(schema);
    run(
        schema.clone(),
        r#"mutation { newGraph(path: "g1", graphType: EVENT) }"#.to_string(),
    )
    .await;
    run(
        schema.clone(),
        r#"mutation { copyGraph(path: "g1", newPath: "g2") }"#.to_string(),
    )
    .await;
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g1") { addNode(time: 1, name: "a") { success } } }"#.to_string(),
    )
    .await;

    assert_eq!(
        run(
            schema.clone(),
            r#"{ graph(path: "g2") { countNodes } }"#.to_string()
        )
        .await,
        json!({ "graph": { "countNodes": 0 } })
    );
    // deleting the source waits for every view of it, and the copy is not one
    tokio::time::timeout(
        Duration::from_secs(20),
        run(
            schema,
            r#"mutation { deleteGraph(path: "g1") }"#.to_string(),
        ),
    )
    .await
    .expect("deleting the source does not wait for its copy");
}

#[tokio::test(flavor = "multi_thread")]
async fn crossed_copies_both_return() {
    let work_dir = tempfile::tempdir().unwrap();
    let (_, schema) = serve_two_clean_graphs(work_dir.path(), &Gate::default()).await;
    let copy = |path: &str, new: &str| {
        run(
            schema.clone(),
            format!(
                r#"mutation {{ copyGraph(path: "{path}", newPath: "{new}", overwrite: true) }}"#
            ),
        )
    };

    for _ in 0..20 {
        let both = async { tokio::join!(copy("g1", "g2"), copy("g2", "g1")) };
        tokio::time::timeout(Duration::from_secs(20), both)
            .await
            .expect("each copy waits only for the graph it replaces");
    }
}

/// Grants read on every graph, and keeps the view it served until told the graph is leaving
/// memory, as a policy that caches filtered views does.
#[derive(Default)]
struct CachesViews {
    data: OnceLock<Data>,
    views: Mutex<Vec<(String, DynGraphWithFolder)>>,
}

impl AuthorizationPolicy for CachesViews {
    fn graph_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError> {
        Ok(Some(GraphPermission::Read { filter: None }))
    }

    fn namespace_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
        Ok(Some(NamespacePermission::Read))
    }

    fn refine_permission<'a>(
        &'a self,
        _ctx: &'a async_graphql::Context<'_>,
        path: &'a str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        _perm: GraphPermission,
    ) -> BoxFuture<'a, Result<MaybeCachedFilteredRead, AuthPolicyError>> {
        Box::pin(async move {
            let (view, _) = self
                .data
                .get()
                .unwrap()
                .load_filtered_pinned(path, version, graph_type, None)
                .await
                .map_err(AuthPolicyError::read_failed)?;
            self.views
                .lock()
                .unwrap()
                .push((path.to_string(), view.clone()));
            Ok(MaybeCachedFilteredRead::FromCache(view))
        })
    }

    fn on_graph_evicted(&self, path: &str, _version: u32) {
        self.views
            .lock()
            .unwrap()
            .retain(|(cached, _)| cached != path);
    }
}

/// A server that caches one graph at a time behind a [`CachesViews`] policy, over clean copies
/// of g1 and g2.
async fn serve_caching_views(work_dir: &Path) -> (Data, Schema, Arc<CachesViews>) {
    drop(serve_two_clean_graphs(work_dir, &Gate::default()).await);
    let policy = Arc::new(CachesViews::default());
    let config = AppConfigBuilder::new().with_cache_capacity(1).build();
    let server = GraphServer::new(work_dir.to_path_buf(), Some(config), Args::default())
        .unwrap()
        .with_auth_policy(policy.clone());
    let data = server.data().clone();
    // the policy reads through a `Data` with no policy of its own
    let unrestricted = Data {
        inner: data.inner.clone(),
        auth_policy: None,
    };
    assert!(policy.data.set(unrestricted).is_ok());
    (data, server.build_schema(None).unwrap(), policy)
}

async fn count_nodes(schema: &Schema, path: &str) {
    let query = format!(r#"{{ graph(path: "{path}") {{ countNodes }} }}"#);
    let res = schema.execute(Request::new(query)).await;
    assert_eq!(res.errors, []);
    assert_eq!(
        res.data.into_json().unwrap(),
        json!({ "graph": { "countNodes": 1 } })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_the_policy_caches_does_not_keep_its_graph_cached() {
    let work_dir = tempfile::tempdir().unwrap();
    let (data, schema, policy) = serve_caching_views(work_dir.path()).await;
    count_nodes(&schema, "g1").await;
    assert_eq!(policy.views.lock().unwrap().len(), 1);

    count_nodes(&schema, "g2").await;
    assert!(
        data.get_cached_graph("g1").await.is_none(),
        "g1 stayed cached with only the policy holding a view of it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_graph_does_not_wait_for_the_views_the_policy_caches() {
    let work_dir = tempfile::tempdir().unwrap();
    let (data, schema, policy) = serve_caching_views(work_dir.path()).await;
    count_nodes(&schema, "g1").await;
    assert_eq!(policy.views.lock().unwrap().len(), 1);

    tokio::time::timeout(Duration::from_secs(20), data.delete_graph("g1"))
        .await
        .expect("the delete has the policy drop its views")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_namespace_does_not_deadlock_with_a_query_reading_one_of_its_graphs() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (_, schema) = serve(work_dir.path(), &gate);
    for g in ["ns/g1", "g2"] {
        run(
            schema.clone(),
            format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
        )
        .await;
    }

    let reading = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "ns/g1") { held { exportTo(path: "g2") } } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    let deleted = tokio::spawn(run(
        schema.clone(),
        r#"mutation { deleteNamespace(path: "ns") }"#.to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;

    // the query still reads ns/g1, and now needs the work dir lock to load g2
    gate.release.add_permits(1);
    let both = async { tokio::join!(reading, deleted) };
    let (reading, deleted) = tokio::time::timeout(Duration::from_secs(20), both)
        .await
        .expect("the delete waits for the query outside the work dir lock");
    assert_eq!(
        reading.unwrap(),
        json!({ "graph": { "held": { "exportTo": true } } })
    );
    assert_eq!(deleted.unwrap(), json!({ "deleteNamespace": true }));
}

const READ_G1: &str = r#"{ graph(path: "ns/g1") { countNodes } }"#;

/// A server with ns/g1 and g2, and four clients running `query` with no gap until dropped.
async fn serve_under_constant_reads(
    query: &'static str,
) -> (tempfile::TempDir, Arc<Schema>, JoinSet<()>) {
    let work_dir = tempfile::tempdir().unwrap();
    let (_, schema) = serve_caching(work_dir.path(), &Gate::default(), 2);
    for g in ["ns/g1", "g2"] {
        run(
            schema.clone(),
            format!(r#"mutation {{ newGraph(path: "{g}", graphType: EVENT) }}"#),
        )
        .await;
    }
    run(
        schema.clone(),
        r#"{ updateGraph(path: "g2") { addNode(time: 1, name: "a") { success } } }"#.to_string(),
    )
    .await;

    let mut readers = JoinSet::new();
    for _ in 0..4 {
        let schema = schema.clone();
        readers.spawn(async move {
            loop {
                // errors once the graph is deleted, which is fine here
                schema.execute(Request::new(query).data(Access::Rw)).await;
            }
        });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    (work_dir, schema, readers)
}

/// Runs `mutation`, which replaces or deletes ns/g1, while queries read ns/g1 with no gap.
async fn mutate_under_constant_reads(mutation: &str) -> Value {
    request_under_constant_reads(Request::new(mutation), READ_G1).await
}

async fn request_under_constant_reads(mutation: Request, query: &'static str) -> Value {
    let (_work_dir, schema, _readers) = serve_under_constant_reads(query).await;
    let res = tokio::time::timeout(
        Duration::from_secs(10),
        schema.execute(mutation.data(Access::Rw)),
    )
    .await
    .expect("the mutation answers while queries keep reading the graph");
    assert_eq!(res.errors, []);
    res.data.into_json().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn overwriting_a_graph_answers_while_queries_keep_reading_it() {
    let copied = mutate_under_constant_reads(
        r#"mutation { copyGraph(path: "g2", newPath: "ns/g1", overwrite: true) }"#,
    )
    .await;
    assert_eq!(copied, json!({ "copyGraph": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_graph_answers_while_queries_keep_reading_it() {
    let deleted = mutate_under_constant_reads(r#"mutation { deleteGraph(path: "ns/g1") }"#).await;
    assert_eq!(deleted, json!({ "deleteGraph": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_namespace_answers_while_queries_keep_reading_one_of_its_graphs() {
    let deleted = mutate_under_constant_reads(r#"mutation { deleteNamespace(path: "ns") }"#).await;
    assert_eq!(deleted, json!({ "deleteNamespace": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn moving_a_graph_over_another_answers_while_queries_keep_reading_that_one() {
    let moved = mutate_under_constant_reads(
        r#"mutation { moveGraph(path: "g2", newPath: "ns/g1", overwrite: true) }"#,
    )
    .await;
    assert_eq!(moved, json!({ "moveGraph": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn moving_a_graph_away_answers_while_queries_keep_reading_it() {
    let moved =
        mutate_under_constant_reads(r#"mutation { moveGraph(path: "ns/g1", newPath: "g3") }"#)
            .await;
    assert_eq!(moved, json!({ "moveGraph": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn uploading_over_a_graph_answers_while_queries_keep_reading_it() {
    let upload_dir = tempfile::tempdir().unwrap();
    let zip = upload_dir.path().join("graph.zip");
    let graph = Graph::new();
    graph.add_node(1, "a", NO_PROPS, None, None).unwrap();
    graph.encode(GraphFolder::new_as_zip(&zip)).unwrap();

    let mut upload = Request::new(
        r#"mutation($file: Upload!) { uploadGraph(path: "ns/g1", graph: $file, overwrite: true) }"#,
    )
    .variables(Variables::from_json(json!({ "file": null })));
    upload.set_upload(
        "variables.file",
        UploadValue {
            filename: "graph.zip".into(),
            content_type: None,
            content: std::fs::File::open(&zip).unwrap(),
        },
    );
    let uploaded = request_under_constant_reads(upload, READ_G1).await;
    assert_eq!(uploaded, json!({ "uploadGraph": "ns/g1" }));
}

const COPY_OVER_G1: &str = r#"mutation { copyGraph(path: "g2", newPath: "g1", overwrite: true) }"#;

/// A server that caches both of g1 and g2, clean and with one node each.
async fn serve_two_cached_graphs(work_dir: &Path, gate: &Gate) -> (Data, Arc<Schema>) {
    drop(serve_two_clean_graphs(work_dir, gate).await);
    serve_caching(work_dir, gate, 2)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_arriving_while_its_graph_is_replaced_is_answered() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (_, schema) = serve_two_cached_graphs(work_dir.path(), &gate).await;
    let reading = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    // waits for the query reading g1
    let replaced = tokio::spawn(run(schema.clone(), COPY_OVER_G1.to_string()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let arriving = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { countNodes } }"#.to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;

    gate.release.add_permits(1);
    let all = async { tokio::join!(reading, replaced, arriving) };
    let (reading, replaced, arriving) = tokio::time::timeout(Duration::from_secs(20), all)
        .await
        .expect("the replacement and the query that arrived during it both answer");
    assert_eq!(reading.unwrap(), json!({ "graph": { "hold": 1 } }));
    assert_eq!(replaced.unwrap(), json!({ "copyGraph": true }));
    assert_eq!(arriving.unwrap(), json!({ "graph": { "countNodes": 1 } }));
}

#[tokio::test(flavor = "multi_thread")]
async fn two_overwrites_of_one_graph_at_once_answer_while_queries_keep_reading_it() {
    let (_work_dir, schema, _readers) = serve_under_constant_reads(READ_G1).await;
    let copy = || {
        run(
            schema.clone(),
            r#"mutation { copyGraph(path: "g2", newPath: "ns/g1", overwrite: true) }"#.to_string(),
        )
    };
    for _ in 0..5 {
        let both = async { tokio::join!(copy(), copy()) };
        tokio::time::timeout(Duration::from_secs(10), both)
            .await
            .expect("both overwrites answer while queries keep reading the graph");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn overwriting_a_graph_answers_while_queries_keep_reading_it_twice_each() {
    let copied = request_under_constant_reads(
        Request::new(r#"mutation { copyGraph(path: "g2", newPath: "ns/g1", overwrite: true) }"#),
        r#"{ a: graph(path: "ns/g1") { countNodes } b: graph(path: "ns/g1") { countNodes } }"#,
    )
    .await;
    assert_eq!(copied, json!({ "copyGraph": true }));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_reading_one_graph_can_load_another_that_is_being_replaced() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (_, schema) = serve_two_cached_graphs(work_dir.path(), &gate).await;
    let reading = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g1") { hold } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();
    // waits for the query reading g1
    let replaced = tokio::spawn(run(schema.clone(), COPY_OVER_G1.to_string()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let crossing = tokio::spawn(run(
        schema.clone(),
        r#"{ graph(path: "g2") { held { exportTo(path: "g1") } } }"#.to_string(),
    ));
    gate.entered.acquire().await.unwrap().forget();

    // the crossing query now holds a view of g2 and asks for g1, which is out of the cache
    gate.release.add_permits(2);
    let all = async { tokio::join!(reading, replaced, crossing) };
    let (reading, replaced, crossing) = tokio::time::timeout(Duration::from_secs(20), all)
        .await
        .expect("the replacement and the query that loads the replaced graph both answer");
    assert_eq!(reading.unwrap(), json!({ "graph": { "hold": 1 } }));
    assert_eq!(replaced.unwrap(), json!({ "copyGraph": true }));
    assert_eq!(
        crossing.unwrap(),
        json!({ "graph": { "held": { "exportTo": true } } })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_overwrite_leaves_its_graph_readable() {
    let work_dir = tempfile::tempdir().unwrap();
    let gate = Gate::default();
    let (_, schema) = serve_two_cached_graphs(work_dir.path(), &gate).await;
    let hold_g1 = || {
        tokio::spawn(run(
            schema.clone(),
            r#"{ graph(path: "g1") { hold } }"#.to_string(),
        ))
    };
    let count_g1 = || {
        tokio::spawn(run(
            schema.clone(),
            r#"{ graph(path: "g1") { countNodes } }"#.to_string(),
        ))
    };

    let first = hold_g1();
    gate.entered.acquire().await.unwrap().forget();
    let replaced = tokio::spawn(run(schema.clone(), COPY_OVER_G1.to_string()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    // loads g1 again once the overwrite has let it go, so the overwrite has to start over
    let second = hold_g1();
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.release.add_permits(1);
    first.await.unwrap();
    gate.entered.acquire().await.unwrap().forget();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // the overwrite now waits for the second query, and makes later ones wait for it
    let mut waiting = count_g1();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut waiting)
            .await
            .is_err(),
        "a query loaded the graph again while the overwrite was starting over"
    );
    replaced.abort();
    assert!(replaced.await.unwrap_err().is_cancelled());

    let answers = async { (waiting.await.unwrap(), count_g1().await.unwrap()) };
    let (waiting, later) = tokio::time::timeout(Duration::from_secs(20), answers)
        .await
        .expect("queries are answered once the overwrite is cancelled");
    assert_eq!(waiting, json!({ "graph": { "countNodes": 1 } }));
    assert_eq!(later, json!({ "graph": { "countNodes": 1 } }));
    gate.release.add_permits(1);
    assert_eq!(second.await.unwrap(), json!({ "graph": { "hold": 1 } }));
}

/// Grants read on every graph, and loads it again to refine the read once the test lets it.
#[derive(Default)]
struct LoadsToRefine {
    data: OnceLock<Data>,
    gate: Gate,
}

impl AuthorizationPolicy for LoadsToRefine {
    fn graph_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<GraphPermission>, AuthPolicyError> {
        Ok(Some(GraphPermission::Read { filter: None }))
    }

    fn namespace_permissions(
        &self,
        _ctx: &async_graphql::Context<'_>,
        _path: &str,
    ) -> Result<Option<NamespacePermission>, AuthPolicyError> {
        Ok(Some(NamespacePermission::Read))
    }

    fn refine_permission<'a>(
        &'a self,
        _ctx: &'a async_graphql::Context<'_>,
        path: &'a str,
        version: Option<u32>,
        graph_type: Option<GqlGraphType>,
        _perm: GraphPermission,
    ) -> BoxFuture<'a, Result<MaybeCachedFilteredRead, AuthPolicyError>> {
        Box::pin(async move {
            self.gate.entered.add_permits(1);
            self.gate.release.acquire().await.unwrap().forget();
            let (view, _) = self
                .data
                .get()
                .unwrap()
                .load_filtered_pinned(path, version, graph_type, None)
                .await
                .map_err(AuthPolicyError::read_failed)?;
            Ok(MaybeCachedFilteredRead::FromCache(view))
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_loading_the_graph_it_refines_is_served_while_the_graph_is_deleted() {
    let work_dir = tempfile::tempdir().unwrap();
    drop(serve_two_clean_graphs(work_dir.path(), &Gate::default()).await);
    let policy = Arc::new(LoadsToRefine::default());
    let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default())
        .unwrap()
        .with_auth_policy(policy.clone());
    let data = server.data().clone();
    let unrestricted = Data {
        inner: data.inner.clone(),
        auth_policy: None,
    };
    assert!(policy.data.set(unrestricted).is_ok());
    let schema = server.build_schema(None).unwrap();

    let reading = tokio::spawn(async move {
        let query = r#"{ graph(path: "g1") { countNodes } }"#;
        let res = schema.execute(Request::new(query)).await;
        assert_eq!(res.errors, []);
        res.data.into_json().unwrap()
    });
    // the query has loaded g1, and its policy is about to load it again
    policy.gate.entered.acquire().await.unwrap().forget();
    let deleted = tokio::spawn(async move { data.delete_graph("g1").await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    policy.gate.release.add_permits(1);
    let both = async { tokio::join!(reading, deleted) };
    let (reading, deleted) = tokio::time::timeout(Duration::from_secs(20), both)
        .await
        .expect("the query is served from the graph it holds, and the delete follows it");
    assert_eq!(reading.unwrap(), json!({ "graph": { "countNodes": 1 } }));
    deleted.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn queries_are_answered_while_their_graph_is_overwritten_with_no_gap() {
    let work_dir = tempfile::tempdir().unwrap();
    let (_, schema) = serve_two_cached_graphs(work_dir.path(), &Gate::default()).await;
    let mut writers = JoinSet::new();
    for _ in 0..4 {
        let schema = schema.clone();
        writers.spawn(async move {
            loop {
                run(schema.clone(), COPY_OVER_G1.to_string()).await;
            }
        });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut readers = JoinSet::new();
    for _ in 0..4 {
        let schema = schema.clone();
        readers.spawn(async move {
            for _ in 0..25 {
                let query = r#"{ graph(path: "g1") { countNodes } }"#.to_string();
                let read = tokio::time::timeout(Duration::from_secs(5), run(schema.clone(), query))
                    .await
                    .expect("a query answers while overwrites of its graph keep coming");
                assert_eq!(read, json!({ "graph": { "countNodes": 1 } }));
            }
        });
    }
    while let Some(reader) = readers.join_next().await {
        reader.unwrap();
    }
    // stopped before the work dir is removed
    writers.shutdown().await;
}

#[cfg(feature = "vectors")]
mod vector_index {
    use super::*;
    use raphtory::prelude::{AdditionOps, Graph, StableEncode};
    use raphtory_graphql::model::graph::vectorised_graph::GqlVectorisedGraph;
    use raphtory_vectors::{
        custom::{serve_custom_embedding, EmbeddingServer},
        storage::OpenAIEmbeddings,
        template::DocumentTemplate,
    };

    #[derive(ExpandObject)]
    struct HoldSearch<'a>(&'a GqlVectorisedGraph);

    #[ExpandObjectFields]
    impl HoldSearch<'_> {
        /// Waits for the test to release it, holding the index as a search does.
        async fn hold(&self, ctx: &async_graphql::Context<'_>) -> bool {
            wait_at(ctx).await;
            true
        }
    }

    #[derive(Clone)]
    struct HoldSearchPlugin;

    impl RegisterPlugin for HoldSearchPlugin {
        fn register(&self, registry: Registry) -> Registry {
            registry.register::<HoldSearch>()
        }
    }

    /// A server that caches one graph at a time, over g1 with a vector index and g2 without.
    /// Loading the index needs the embedding server, so it is returned to be kept running.
    async fn serve_vectorised(
        work_dir: &Path,
        gate: &Gate,
        embedding_port: u16,
        read_only: bool,
    ) -> (Data, Arc<Schema>, EmbeddingServer) {
        for name in ["g1", "g2"] {
            let graph = Graph::new();
            graph
                .add_node(0, "a", [("doc", "a".to_string())], None, None)
                .unwrap();
            graph.encode(work_dir.join(name)).unwrap();
        }
        fn embedding(text: &str) -> Vec<f32> {
            vec![text.len() as f32, 1.0]
        }
        let embedding_server = serve_custom_embedding(None, embedding_port, embedding).await;
        {
            let server = GraphServer::new(work_dir.to_path_buf(), None, Args::default()).unwrap();
            let template = DocumentTemplate {
                node_template: Some("{{ properties.doc }}".to_owned()),
                edge_template: None,
            };
            let embeddings =
                OpenAIEmbeddings::new("whatever", format!("http://localhost:{embedding_port}"));
            server
                .vectorise_graph("g1", &template, embeddings)
                .await
                .unwrap();
        } // dropping the server flushes the graph and its index

        let config = AppConfigBuilder::new()
            .with_cache_capacity(1)
            .with_cache_read_only(read_only)
            .build();
        let server = GraphServer::new(work_dir.to_path_buf(), Some(config), Args::default())
            .unwrap()
            .with_schema_data(gate.clone())
            .with_schema_plugin(HoldSearchPlugin);
        let data = server.data().clone();
        let schema = Arc::new(server.build_schema(None).unwrap());
        (data, schema, embedding_server)
    }

    async fn count_nodes(schema: &Arc<Schema>, path: &str) {
        run(
            schema.clone(),
            format!(r#"{{ graph(path: "{path}") {{ countNodes }} }}"#),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_graph_with_a_vector_index_no_query_is_reading_is_evicted() {
        let work_dir = tempfile::tempdir().unwrap();
        let (data, schema, _embedding_server) =
            serve_vectorised(work_dir.path(), &Gate::default(), 1781, false).await;
        count_nodes(&schema, "g1").await;
        assert!(data
            .get_cached_graph("g1")
            .await
            .is_some_and(|graph| graph.vectors().is_some()));

        count_nodes(&schema, "g2").await;
        assert!(
            data.get_cached_graph("g1").await.is_none(),
            "g1 stayed cached with no query reading it"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_vector_search_keeps_its_read_only_graph_cached() {
        let work_dir = tempfile::tempdir().unwrap();
        let gate = Gate::default();
        let (data, schema, _embedding_server) =
            serve_vectorised(work_dir.path(), &gate, 1782, true).await;
        let held = tokio::spawn(run(
            schema.clone(),
            r#"{ vectorisedGraph(path: "g1") { hold } }"#.to_string(),
        ));
        gate.entered.acquire().await.unwrap().forget();

        count_nodes(&schema, "g2").await;
        assert!(
            data.get_cached_graph("g1").await.is_some(),
            "g1 was evicted while a vector search was reading it"
        );
        gate.release.add_permits(1);
        assert_eq!(
            held.await.unwrap(),
            json!({ "vectorisedGraph": { "hold": true } })
        );
    }
}
