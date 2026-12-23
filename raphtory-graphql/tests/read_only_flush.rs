//! Its own test binary: the flush runs on a pool thread, so only a global subscriber sees its log.
use raphtory::prelude::*;
use raphtory_api::core::storage::graph_folder::GraphPaths;
use raphtory_graphql::{config::app_config::AppConfigBuilder, data::Data};
use std::{
    io,
    sync::{Arc, Mutex},
};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Logs {
    type Writer = Logs;

    fn make_writer(&'a self) -> Logs {
        self.clone()
    }
}

#[tokio::test]
async fn reopening_a_read_only_graph_writable_logs_no_flush_error() {
    let logs = Logs::default();
    tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .init();
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("g")).unwrap();
    Graph::new().encode(tmp.path().join("g")).unwrap();
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());
    let served = data.get_graph_unchecked("g").await.unwrap();
    let version = tmp.path().join("g").active_version().unwrap();
    drop(served);

    data.set_writable("g", true);
    data.replace_graph_with_version("g", version).await.unwrap();

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(!logs.contains("Failed to flush"), "{logs}");
}
