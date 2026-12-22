#![allow(dead_code)] // each test binary uses only part of this
use raphtory::db::api::storage::storage::Args;
use raphtory_graphql::{
    config::app_config::AppConfigBuilder,
    server::{GraphServer, RunningGraphServer},
};
use std::{
    fmt::Debug,
    sync::{Arc, Mutex},
};
use tempfile::TempDir;
use tracing::{
    field::{Field, Visit},
    Event, Level, Subscriber,
};
use tracing_subscriber::{layer::Context, Layer};

/// Keeps the message of every warning that reaches it.
#[derive(Clone, Default)]
pub struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    pub fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }

    pub fn has(&self, message: &str) -> bool {
        self.all().iter().any(|warning| warning == message)
    }
}

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }
}

/// Starts a server with `log_level` in a new working directory, kept alive with it.
pub async fn start_server(log_level: &str) -> (RunningGraphServer, TempDir) {
    start_server_with(AppConfigBuilder::new().with_log_level(log_level.to_owned())).await
}

/// Starts a server with `config` in a new working directory, kept alive with it.
pub async fn start_server_with(config: &mut AppConfigBuilder) -> (RunningGraphServer, TempDir) {
    let work_dir = tempfile::tempdir().unwrap();
    let config = config.build();
    let server = GraphServer::new(work_dir.path().to_path_buf(), Some(config), Args::default())
        .unwrap()
        .start_with_port(0)
        .await
        .unwrap();
    (server, work_dir)
}

/// The server answers `/health`.
pub async fn assert_serving(server: &RunningGraphServer) {
    let health = reqwest::get(format!("http://localhost:{}/health", server.port()))
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
}
