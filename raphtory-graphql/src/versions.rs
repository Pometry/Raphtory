//! The version of each graph a request was served, returned as `extensions.versions`.

use crate::data::Data;
use async_graphql::{
    async_trait,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextExecute, NextPrepareRequest},
    Context, Name, Request, Response, ServerResult, Value,
};
use parking_lot::Mutex;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Default)]
struct Served(Arc<Mutex<BTreeMap<String, u64>>>);

/// Adds `extensions.versions: {path: version}` to every response that read a graph.
pub(crate) struct VersionsExtension;

impl ExtensionFactory for VersionsExtension {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Recorder(Served::default()))
    }
}

struct Recorder(Served);

#[async_trait::async_trait]
impl Extension for Recorder {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        next.run(ctx, request.data(self.0.clone())).await
    }

    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        operation_name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        let response = next.run(ctx, operation_name).await;
        let served = std::mem::take(&mut *self.0 .0.lock());
        if served.is_empty() {
            return response;
        }
        // Read at the end, so a write's answer covers its own records.
        let live = |path: &str| ctx.data_opt::<Data>()?.live_version(path);
        let versions = served
            .into_iter()
            .map(|(path, version)| {
                let version = live(&path).map_or(version, |live| live.max(version));
                (Name::new(path), Value::from(version))
            })
            .collect();
        response.extension("versions", Value::Object(versions))
    }
}

/// Record that `path` was served at `version`. If a request reads several versions of one path,
/// the newest is reported.
pub(crate) fn record(ctx: &Context<'_>, path: &str, version: u32) {
    if let Some(served) = ctx.data_opt::<Served>() {
        let mut served = served.0.lock();
        let entry = served.entry(path.to_owned()).or_insert(version.into());
        *entry = (*entry).max(version.into());
    }
}

#[cfg(test)]
mod tests {
    use super::VersionsExtension;
    use crate::{
        auth_policy::{
            auth_policy_tests::FakePolicy, AuthPolicyError, AuthorizationPolicy, GraphPermission,
            MaybeCachedFilteredRead, NamespacePermission,
        },
        config::app_config::AppConfigBuilder,
        data::{Data, ReadHold},
        model::{graph::GqlGraphType, App},
        test_support::{run_query, run_query_as_user, write_versions},
    };
    use async_graphql::{dynamic::Schema, BatchRequest, Executor, Request};
    use futures_util::future::BoxFuture;
    use parking_lot::Mutex;
    use raphtory_api::core::storage::graph_folder::GraphPaths;
    use serde_json::{json, Value};
    use std::sync::Arc;
    use tempfile::TempDir;

    /// `g` with versions 0..=3 (k has 10 + k nodes) and 2 active, `h` with only version 0.
    fn read_only_graphs(capacity: u64) -> (TempDir, Data) {
        let tmp = TempDir::new().unwrap();
        write_versions(&tmp.path().join("g"), 3, 2);
        write_versions(&tmp.path().join("h"), 0, 0);
        let config = AppConfigBuilder::new()
            .with_cache_read_only(true)
            .with_cache_capacity(capacity)
            .build();
        let data = Data::new(tmp.path(), &config, Default::default());
        (tmp, data)
    }

    fn schema(data: &Data) -> Schema {
        App::create_schema()
            .extension(VersionsExtension)
            .data(data.clone())
            .finish()
            .unwrap()
    }

    async fn query(schema: &Schema, query: &str) -> Value {
        serde_json::to_value(run_query(schema, query).await).unwrap()
    }

    fn code(response: &Value) -> &Value {
        &response["errors"][0]["extensions"]["code"]
    }

    #[tokio::test]
    async fn min_version() {
        let (_tmp, data) = read_only_graphs(8);
        let schema = schema(&data);

        let ok = query(
            &schema,
            r#"{ graph(path: "g", minVersion: 2) { countNodes } }"#,
        )
        .await;
        assert_eq!(ok["data"]["graph"]["countNodes"], 12);
        assert_eq!(ok["extensions"]["versions"], json!({"g": 2}));

        let behind = query(
            &schema,
            r#"{ graph(path: "g", minVersion: 3) { countNodes } }"#,
        )
        .await;
        assert_eq!(code(&behind), "VERSION_BEHIND");
        let message = behind["errors"][0]["message"].as_str().unwrap();
        assert!(message.contains("version 2") && message.contains("minVersion 3"));
        assert_eq!(behind["extensions"]["versions"], json!({"g": 2}));

        let pinned = query(
            &schema,
            r#"{ graph(path: "g", version: 1, minVersion: 1) { countNodes } }"#,
        )
        .await;
        assert_eq!(pinned["data"]["graph"]["countNodes"], 11);

        for path in ["g", "nope"] {
            let conflict = query(
                &schema,
                &format!(
                    r#"{{ graph(path: "{path}", version: 1, minVersion: 2) {{ countNodes }} }}"#
                ),
            )
            .await;
            assert_eq!(code(&conflict), "VERSION_CONFLICT");
            assert_eq!(conflict["extensions"]["versions"], Value::Null);
        }

        // An inactive version newer than the active one is readable, but the active one is behind.
        let newer = query(
            &schema,
            r#"{ graph(path: "g", version: 3, minVersion: 3) { countNodes } }"#,
        )
        .await;
        assert_eq!(code(&newer), "VERSION_BEHIND");
    }

    #[tokio::test]
    async fn a_live_version_answers_min_version_and_is_reported() {
        let (_tmp, data) = read_only_graphs(8);
        data.work_dir()
            .set_live_version(|path| (path == "g").then_some(5));
        let schema = schema(&data);

        let ok = query(
            &schema,
            r#"{ graph(path: "g", minVersion: 5) { countNodes } }"#,
        )
        .await;
        assert_eq!(ok["data"]["graph"]["countNodes"], 12, "{ok}");
        assert_eq!(ok["extensions"]["versions"], json!({"g": 5}));

        let behind = query(
            &schema,
            r#"{ graph(path: "g", minVersion: 6) { countNodes } }"#,
        )
        .await;
        assert_eq!(code(&behind), "VERSION_BEHIND");
        let message = behind["errors"][0]["message"].as_str().unwrap();
        assert!(message.contains("version 5") && message.contains("minVersion 6"));

        let other = query(&schema, r#"{ graph(path: "h") { countNodes } }"#).await;
        assert_eq!(other["extensions"]["versions"], json!({"h": 0}));
    }

    #[tokio::test]
    async fn a_min_version_beyond_u32_is_behind() {
        let (_tmp, data) = read_only_graphs(8);
        let behind = query(
            &schema(&data),
            r#"{ graph(path: "g", minVersion: 4294967296) { countNodes } }"#,
        )
        .await;
        assert_eq!(code(&behind), "VERSION_BEHIND", "{behind}");
    }

    #[tokio::test]
    async fn version_not_found_code() {
        let (_tmp, data) = read_only_graphs(8);
        let response = query(
            &schema(&data),
            r#"{ graph(path: "g", version: 99) { countNodes } }"#,
        )
        .await;
        assert_eq!(code(&response), "VERSION_NOT_FOUND");
    }

    #[tokio::test]
    async fn versions_extension() {
        let (_tmp, data) = read_only_graphs(8);
        let schema = schema(&data);

        let both = query(
            &schema,
            r#"{ a: graph(path: "g", version: 1) { countNodes } b: graph(path: "h") { countNodes } }"#,
        )
        .await;
        assert_eq!(both["extensions"]["versions"], json!({"g": 1, "h": 0}));

        let newest = query(
            &schema,
            r#"{ a: graph(path: "g", version: 1) { countNodes } b: graph(path: "g") { countNodes } }"#,
        )
        .await;
        assert_eq!(newest["extensions"]["versions"], json!({"g": 2}));

        let none = query(&schema, "{ hello }").await;
        assert_eq!(none["extensions"]["versions"], Value::Null);

        let batch = schema
            .execute_batch(BatchRequest::Batch(vec![
                Request::new(r#"{ graph(path: "g", version: 0) { countNodes } }"#),
                Request::new(r#"{ graph(path: "h") { countNodes } }"#),
            ]))
            .await;
        let batch = serde_json::to_value(batch).unwrap();
        assert_eq!(batch[0]["extensions"]["versions"], json!({"g": 0}));
        assert_eq!(batch[1]["extensions"]["versions"], json!({"h": 0}));

        let swapped = query(
            &schema,
            r#"mutation { setActiveVersion(graphPath: "g", version: 1) }"#,
        )
        .await;
        assert_eq!(swapped["extensions"]["versions"], json!({"g": 1}));
    }

    /// A caller who may not read `g` asking for a version of it gets null and no error, the
    /// same for a version on disk, one that is not, and a graph that does not exist: the answer
    /// does not tell which versions exist. The same caller reads `h`.
    #[tokio::test]
    async fn hidden_graph_has_no_version() {
        let (_tmp, mut data) = read_only_graphs(8);
        data.set_auth_policy(Arc::new(
            FakePolicy::default()
                .with_namespace("", NamespacePermission::Read)
                .with_graph("h", GraphPermission::Read { filter: None }),
        ));
        let schema = schema(&data);
        let hidden = [
            r#"{ graph(path: "g", version: 1) { countNodes } }"#,
            r#"{ graph(path: "g", version: 99) { countNodes } }"#,
            r#"{ graph(path: "g", version: 1, minVersion: 1) { countNodes } }"#,
            r#"{ graph(path: "g", minVersion: 99) { countNodes } }"#,
            r#"{ graph(path: "missing", version: 1) { countNodes } }"#,
        ];
        for query in hidden {
            let response = serde_json::to_value(run_query_as_user(&schema, query).await);
            let response = response.unwrap();
            assert_eq!(response["data"]["graph"], Value::Null, "{query}: {response}");
            assert_eq!(response["errors"], Value::Null, "{query}: {response}");
            assert_eq!(response["extensions"]["versions"], Value::Null, "{query}");
        }
        // the control: a graph it may read
        let read = r#"{ graph(path: "h", version: 0) { countNodes } }"#;
        let response = serde_json::to_value(run_query_as_user(&schema, read).await).unwrap();
        assert_eq!(response["data"]["graph"]["countNodes"], 10, "{response}");
    }

    #[tokio::test]
    async fn active_version_keeps_raph_json_meaning() {
        let (_tmp, data) = read_only_graphs(8);
        let response = query(
            &schema(&data),
            r#"{ graph(path: "g", version: 0) { activeVersion versions } }"#,
        )
        .await;
        assert_eq!(response["data"]["graph"]["activeVersion"], 2);
        assert_eq!(response["data"]["graph"]["versions"], json!([0, 1, 2, 3]));
    }

    #[tokio::test]
    async fn a_read_hold_serves_the_held_version_and_writes_follow_the_active_one() {
        let (tmp, data) = read_only_graphs(8);
        let held = Arc::new(Mutex::new(true));
        let holding = held.clone();
        data.work_dir().set_read_hold(move |path, _| {
            (path == "g" && *holding.lock()).then_some(ReadHold::At(1))
        });
        let schema = schema(&data);

        let read = query(
            &schema,
            r#"{ graph(path: "g") { countNodes activeVersion } }"#,
        )
        .await;
        assert_eq!(
            read["data"]["graph"],
            json!({"countNodes": 11, "activeVersion": 1})
        );
        assert_eq!(read["extensions"]["versions"], json!({"g": 1}));
        for behind in [
            r#"{ graph(path: "g", minVersion: 2) { countNodes } }"#,
            r#"{ graph(path: "g", version: 3, minVersion: 2) { countNodes } }"#,
        ] {
            assert_eq!(
                code(&query(&schema, behind).await),
                "VERSION_BEHIND",
                "{behind}"
            );
        }
        // Exact reads are not held; reading the active version also caches it.
        for (version, nodes) in [(3, 13), (2, 12)] {
            let exact = query(
                &schema,
                &format!(r#"{{ graph(path: "g", version: {version}) {{ countNodes }} }}"#),
            )
            .await;
            assert_eq!(exact["data"]["graph"]["countNodes"], nodes);
        }

        let listed = query(
            &schema,
            r#"{ root { graphs { list { path nodeCount } } } graphMetadata(path: "g") { nodeCount } }"#,
        )
        .await;
        assert_eq!(
            listed["data"]["root"]["graphs"]["list"],
            json!([{"path": "g", "nodeCount": 11}, {"path": "h", "nodeCount": 10}])
        );
        assert_eq!(listed["data"]["graphMetadata"]["nodeCount"], 11);

        let copied = query(
            &schema,
            r#"mutation { copyGraph(path: "g", newPath: "c") }"#,
        )
        .await;
        assert_eq!(
            copied["extensions"]["versions"],
            json!({"g": 1}),
            "{copied}"
        );
        let copy = query(&schema, r#"{ graph(path: "c") { countNodes } }"#).await;
        assert_eq!(copy["data"]["graph"]["countNodes"], 11);

        query(
            &schema,
            r#"mutation { setActiveVersion(graphPath: "g", version: 3) }"#,
        )
        .await;
        assert_eq!(tmp.path().join("g").active_version().unwrap(), 3);
        let read = query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
        assert_eq!(read["data"]["graph"]["countNodes"], 11);

        *held.lock() = false;
        let read = query(&schema, r#"{ graph(path: "g") { countNodes } }"#).await;
        assert_eq!(read["data"]["graph"]["countNodes"], 13);
        assert_eq!(read["extensions"]["versions"], json!({"g": 3}));
    }

    #[tokio::test]
    async fn a_hidden_graph_reads_as_missing_and_can_still_be_deleted() {
        let (tmp, data) = read_only_graphs(8);
        write_versions(&tmp.path().join("ns/k"), 0, 0);
        data.work_dir()
            .set_read_hold(|path, _| (path != "g").then_some(ReadHold::Hidden));
        let schema = schema(&data);

        let missing = query(&schema, r#"{ graph(path: "nope") { countNodes } }"#).await;
        for read in [
            r#"{ graph(path: "h") { countNodes } }"#,
            r#"{ graph(path: "h", version: 0) { countNodes } }"#,
            r#"{ graphMetadata(path: "h") { nodeCount } }"#,
            r#"{ graph(path: "ns/k") { countNodes } }"#,
            r#"mutation { copyGraph(path: "h", newPath: "c") }"#,
        ] {
            let response = query(&schema, read).await;
            assert_eq!(code(&response), code(&missing), "{read}");
            let message = response["errors"][0]["message"].as_str().unwrap();
            assert!(message.ends_with("' does not exist"), "{read}: {message}");
            assert_eq!(response["extensions"]["versions"], Value::Null);
        }
        assert!(!tmp.path().join("c").exists());
        let listed = query(
            &schema,
            r#"{ root { graphs { list { path } } } namespace(path: "ns") { graphs { list { path } } } }"#,
        )
        .await;
        assert_eq!(
            listed["data"]["root"]["graphs"]["list"],
            json!([{"path": "g"}])
        );
        assert_eq!(listed["data"]["namespace"]["graphs"]["list"], json!([]));

        for (mutation, folder) in [
            (r#"mutation { deleteGraph(path: "h") }"#, "h"),
            (r#"mutation { deleteNamespace(path: "ns") }"#, "ns"),
        ] {
            let deleted = query(&schema, mutation).await;
            assert_eq!(deleted["errors"], Value::Null, "{mutation}: {deleted}");
            assert!(!tmp.path().join(folder).exists(), "{mutation}");
        }
    }

    /// Grants read on everything and records what the server tells it.
    #[derive(Default)]
    struct RecordingPolicy {
        refined: Mutex<Vec<(String, Option<u32>)>>,
        evicted: Mutex<Vec<(String, u32)>>,
    }

    impl AuthorizationPolicy for RecordingPolicy {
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
            _graph_type: Option<GqlGraphType>,
            _perm: GraphPermission,
        ) -> BoxFuture<'a, Result<MaybeCachedFilteredRead, AuthPolicyError>> {
            self.refined.lock().push((path.to_owned(), version));
            Box::pin(std::future::ready(Ok(MaybeCachedFilteredRead::Filter(
                None,
            ))))
        }

        fn on_graph_evicted(&self, path: &str, version: u32) {
            self.evicted.lock().push((path.to_owned(), version));
        }
    }

    #[tokio::test]
    async fn refine_and_eviction_see_the_version() {
        let (_tmp, mut data) = read_only_graphs(1);
        let policy = Arc::new(RecordingPolicy::default());
        data.set_auth_policy(policy.clone());
        let schema = schema(&data);

        for (query, nodes) in [
            (r#"{ graph(path: "g", version: 1) { countNodes } }"#, 11),
            (r#"{ graph(path: "g") { countNodes } }"#, 12),
            (r#"{ graph(path: "h") { countNodes } }"#, 10),
        ] {
            let response = serde_json::to_value(run_query_as_user(&schema, query).await).unwrap();
            assert_eq!(response["data"]["graph"]["countNodes"], nodes, "{query}");
        }

        assert_eq!(
            *policy.refined.lock(),
            [
                ("g".to_owned(), Some(1)),
                ("g".to_owned(), None),
                ("h".to_owned(), None)
            ]
        );
        let evicted = policy.evicted.lock().clone();
        // Only the pinned instance of version 1 can report 1: not the key, not raph.json.
        assert!(evicted.contains(&("g".to_owned(), 1)), "{evicted:?}");
        assert!(
            evicted
                .iter()
                .all(|(path, version)| path == "g" && [1, 2].contains(version)),
            "{evicted:?}"
        );
    }
}
