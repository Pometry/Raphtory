//! A graph a query is reading stays in the graph cache until the query is done.

use async_graphql::{dynamic::Schema, Request};
use dynamic_graphql::{internal::Registry, ExpandObject, ExpandObjectFields};
use futures_util::future::BoxFuture;
use raphtory::{db::api::storage::storage::Args, prelude::GraphViewOps};
use raphtory_graphql::{
    auth::Access,
    auth_policy::{
        AuthPolicyError, AuthorizationPolicy, GraphPermission, MaybeCachedFilteredRead,
        NamespacePermission,
    },
    config::app_config::AppConfigBuilder,
    data::Data,
    model::graph::{graph::GqlGraph, GqlGraphType},
    plugin::schema::RegisterPlugin,
    rayon::blocking_compute,
    server::GraphServer,
};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{runtime::Handle, sync::Semaphore};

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

    /// Like `hold`, but waits in a compute job that has the bare view and no pin, as the jobs of
    /// nodes and edges do.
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

async fn wait_at(ctx: &async_graphql::Context<'_>) {
    let gate = ctx.data_unchecked::<Gate>();
    gate.entered.add_permits(1);
    gate.release.acquire().await.unwrap().forget();
}

#[derive(Clone)]
struct HoldPlugin;

impl RegisterPlugin for HoldPlugin {
    fn register(&self, registry: Registry) -> Registry {
        registry.register::<Hold>()
    }
}

/// A server that caches one graph at a time.
fn serve(work_dir: &Path, gate: &Gate) -> (Data, Arc<Schema>) {
    let config = AppConfigBuilder::new().with_cache_capacity(1).build();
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
        let (_, schema) = serve(work_dir.path(), &gate);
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
    .expect("replacing the parent does not wait on the parent's own pin");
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
        let (_, schema) = serve(work_dir.path(), &gate);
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
    // waits for the delete to drop g1 from the cache, then loads it again and pins it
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
        let (_, schema) = serve(work_dir.path(), &gate);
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
