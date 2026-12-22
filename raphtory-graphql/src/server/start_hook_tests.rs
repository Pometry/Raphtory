use crate::{
    config::app_config::AppConfigBuilder,
    model::QueryRoot,
    plugin::{schema::RegisterPlugin, server::extension::ServerExtension},
    server::ServerError,
    GraphServer,
};
use dynamic_graphql::{internal::Registry, Context, ExpandObject, ExpandObjectFields, Result};
use raphtory::prelude::Args;
use serde_json::{json, Value};
use std::{
    future::{ready, Ready},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tempfile::{tempdir, TempDir};

fn built() -> (GraphServer, TempDir) {
    let work_dir = tempdir().unwrap();
    let server = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default());
    (server.unwrap(), work_dir)
}

type Hooked = Ready<std::result::Result<GraphServer, ServerError>>;

/// A hook that counts its runs in `runs`.
fn counting(runs: &Arc<AtomicUsize>) -> impl FnOnce(GraphServer) -> Hooked + Send + Sync {
    let runs = runs.clone();
    move |server| {
        runs.fetch_add(1, Ordering::SeqCst);
        ready(Ok(server))
    }
}

fn ran(runs: &AtomicUsize) -> usize {
    runs.load(Ordering::SeqCst)
}

#[derive(Clone)]
struct Added(String);

#[derive(ExpandObject)]
struct AddedQuery<'a>(&'a QueryRoot);

#[ExpandObjectFields]
impl<'a> AddedQuery<'a> {
    fn added(ctx: &Context) -> Result<String> {
        Ok(ctx.data::<Added>()?.0.clone())
    }
}

#[derive(Clone)]
struct AddedPlugin;

impl RegisterPlugin for AddedPlugin {
    fn register(&self, registry: Registry) -> Registry {
        registry.register::<AddedQuery>()
    }
}

async fn ask_added(port: u16) -> Value {
    let request = reqwest::Client::new().post(format!("http://localhost:{port}/"));
    let answer = request.json(&json!({ "query": "{ added }" })).send().await;
    answer.unwrap().json().await.unwrap()
}

#[tokio::test]
async fn a_start_hook_runs_once_at_start_and_not_at_build() {
    let runs = Arc::new(AtomicUsize::new(0));
    let (server, _work_dir) = built();
    let server = server.with_on_start(counting(&runs));
    assert_eq!(ran(&runs), 0);

    let running = server.start_with_port(0).await.unwrap();
    assert_eq!(ran(&runs), 1);
    running.stop().await;
    running.wait().await.unwrap();
    assert_eq!(ran(&runs), 1);
}

#[tokio::test]
async fn what_a_start_hook_adds_to_the_server_is_served() {
    let (server, _work_dir) = built();
    let server = server.with_on_start(|server| async {
        let server = server.with_schema_data(Added("at start".to_owned()));
        Ok(server.with_schema_plugin(AddedPlugin))
    });
    let running = server.start_with_port(0).await.unwrap();
    let answer = ask_added(running.port()).await;
    assert_eq!(answer["data"], json!({ "added": "at start" }), "{answer}");
    running.stop().await;
}

#[tokio::test]
async fn a_start_hook_can_wait_on_the_runtime_the_server_starts_on() {
    let waited = Arc::new(AtomicUsize::new(0));
    let (server, _work_dir) = built();
    let server = server.with_on_start({
        let waited = waited.clone();
        |server| async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tokio::spawn(async move { waited.fetch_add(1, Ordering::SeqCst) })
                .await
                .unwrap();
            Ok(server)
        }
    });
    let running = server.start_with_port(0).await.unwrap();
    assert_eq!(ran(&waited), 1);
    running.stop().await;
}

#[tokio::test]
async fn start_hooks_run_in_the_order_they_were_added() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let noting = |name: &'static str| {
        let order = order.clone();
        move |server: GraphServer| {
            order.lock().unwrap().push(name);
            ready(Ok(server))
        }
    };
    let nested = noting("added by the second");
    let second = noting("second");
    let (server, _work_dir) = built();
    let server = server
        .with_on_start(noting("first"))
        .with_on_start(move |server| async move { Ok(second(server).await?.with_on_start(nested)) })
        .with_on_start(noting("third"));
    assert!(order.lock().unwrap().is_empty());

    let running = server.start_with_port(0).await.unwrap();
    let ran = order.lock().unwrap().clone();
    assert_eq!(ran, ["first", "second", "third", "added by the second"]);
    running.stop().await;
}

#[tokio::test]
async fn a_failing_start_hook_fails_the_start_with_its_error() {
    let later = Arc::new(AtomicUsize::new(0));
    let (server, work_dir) = built();
    let server = server
        .with_on_start(|_| async {
            let error = std::io::Error::other("the hook could not start");
            Err(ServerError::config_error(error))
        })
        .with_on_start(counting(&later));
    let Err(error) = server.start_with_port(0).await else {
        panic!("the server started though its hook failed");
    };
    let error = error.to_string();
    assert!(error.contains("the hook could not start"), "{error}");
    assert_eq!(ran(&later), 0);

    // the failed start does not keep the working directory locked
    let again = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default());
    let running = again.unwrap().start_with_port(0).await.unwrap();
    running.stop().await;
}

#[tokio::test]
async fn a_server_dropped_without_starting_never_runs_its_start_hook() {
    let runs = Arc::new(AtomicUsize::new(0));
    let (server, _work_dir) = built();
    let server = server.with_on_start(counting(&runs));
    drop(server);
    assert_eq!(ran(&runs), 0);
    assert_eq!(
        Arc::strong_count(&runs),
        1,
        "the dropped hook is still held"
    );
}

#[tokio::test]
async fn building_the_schema_runs_no_start_hook() {
    let runs = Arc::new(AtomicUsize::new(0));
    let (server, _work_dir) = built();
    let server = server.with_on_start(counting(&runs));
    server.build_schema(None).unwrap();
    assert_eq!(ran(&runs), 0);
}

#[tokio::test]
async fn no_start_hook_runs_when_the_working_directory_is_locked_by_another_server() {
    let (first, work_dir) = built();
    let running = first.start_with_port(0).await.unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let second = GraphServer::new(work_dir.path().to_path_buf(), None, Args::default());
    let second = second.unwrap().with_on_start(counting(&runs));
    let error = second.start_with_port(0).await.unwrap_err().to_string();
    assert!(error.contains("already in use"), "{error}");
    assert_eq!(ran(&runs), 0);
    running.stop().await;
}

#[derive(clap::Args, Debug, Clone)]
struct Deferring {
    #[arg(skip)]
    runs: Arc<AtomicUsize>,
}

impl ServerExtension for Deferring {
    fn name(&self) -> &str {
        "deferring"
    }

    fn apply(&self, server: GraphServer) -> std::result::Result<GraphServer, ServerError> {
        Ok(server.with_on_start(counting(&self.runs)))
    }

    fn update_from_json(&mut self, _: &Value) -> std::result::Result<(), ServerError> {
        Ok(())
    }

    fn to_json(&self) -> std::result::Result<Value, ServerError> {
        Ok(json!({}))
    }
}

#[tokio::test]
async fn a_hook_an_extension_adds_runs_at_start_and_not_when_the_config_is_read() {
    let runs = Arc::new(AtomicUsize::new(0));
    let mut config = AppConfigBuilder::new();
    config.with_extension(Deferring { runs: runs.clone() });
    let work_dir = tempdir().unwrap();
    let work_dir = work_dir.path().to_path_buf();
    let server = GraphServer::new(work_dir, Some(config.build()), Args::default()).unwrap();
    assert!(json!(server.config()).is_object());
    assert_eq!(ran(&runs), 0);

    let running = server.start_with_port(0).await.unwrap();
    assert_eq!(ran(&runs), 1);
    running.stop().await;
}
