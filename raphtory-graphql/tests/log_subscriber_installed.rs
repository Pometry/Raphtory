//! Its own test binary: it installs the process-wide log subscriber before a server starts.
use raphtory_graphql::GraphServer;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tracing::{Event, Subscriber};
use tracing_subscriber::{layer::Context, Layer};

/// Counts the events that reach it with the message `probe`.
struct Seen(Arc<AtomicUsize>);

impl<S: Subscriber> Layer<S> for Seen {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().target() == "raphtory" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A process that already has a log subscriber starts a server with an extra log layer: the
/// layer sees the server's events, or the start fails saying why it cannot.
// Fails today: the server's subscriber is not installed, quietly, so the layer sees nothing.
#[tokio::test]
async fn a_log_layer_is_attached_or_refused_when_a_subscriber_is_already_installed() {
    tracing_subscriber::fmt().with_writer(std::io::sink).init();
    let seen = Arc::new(AtomicUsize::new(0));
    let tmp = tempfile::tempdir().unwrap();
    let started = GraphServer::new(tmp.path().to_path_buf(), None, Default::default())
        .unwrap()
        .with_log_layer(Seen(seen.clone()))
        .start_with_port(0)
        .await;
    match started {
        Err(error) => assert!(error.to_string().contains("subscriber"), "{error}"),
        Ok(server) => {
            tracing::error!(target: "raphtory", "probe");
            server.stop().await;
            assert!(seen.load(Ordering::Relaxed) > 0, "the layer saw no event");
        }
    }
}
