use super::PyGraphServer;
use crate::GraphServer;
use pyo3::Python;
use raphtory::{db::api::storage::storage::Args, python::utils::block_on};
use std::{
    path::Path,
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;

fn built(work_dir: &Path) -> GraphServer {
    GraphServer::new(work_dir.to_path_buf(), None, Args::default()).unwrap()
}

/// A start hook that needs the interpreter runs while `start` waits for the server to come online.
#[test]
fn a_start_hook_that_needs_the_interpreter_runs_while_start_waits() {
    Python::initialize();
    let work_dir = tempdir().unwrap();
    let server = built(work_dir.path()).with_on_start(|server| {
        Python::attach(|_| ());
        Ok(server)
    });
    Python::attach(|py| {
        let mut server = PyGraphServer(Some(server));
        let mut running = server.start(py, Some(0), 10_000).unwrap();
        running.stop_server(py).unwrap();
    });
}

/// A server whose start hooks outlast `timeout_ms` is stopped once it comes online, and lets go of
/// its working directory.
#[test]
fn a_server_that_comes_online_after_the_timeout_is_stopped() {
    Python::initialize();
    let work_dir = tempdir().unwrap();
    let (running_tx, running_rx) = crossbeam_channel::unbounded();
    let (go_tx, go_rx) = crossbeam_channel::unbounded::<()>();
    let server = built(work_dir.path()).with_on_start(move |server| {
        running_tx.send(()).unwrap();
        go_rx.recv().unwrap();
        Ok(server)
    });
    let error = Python::attach(|py| {
        let started = PyGraphServer(Some(server)).start(py, Some(0), 100);
        started.err().map(|error| error.to_string())
    });
    let error = error.expect("the server started though its hook had not returned");
    assert!(
        error.contains("Failed to start server in 100 milliseconds"),
        "{error}"
    );
    running_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let start_another = || block_on(built(work_dir.path()).start_with_port(0));
    let refused = start_another().err().map(|error| error.to_string());
    assert!(refused.is_some_and(|error| error.contains("already in use")));

    go_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let running = loop {
        match start_another() {
            Ok(running) => break running,
            Err(error) if error.to_string().contains("already in use") => {
                assert!(
                    Instant::now() < deadline,
                    "the late server was never stopped"
                );
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("{error}"),
        }
    };
    block_on(async {
        running.stop().await;
        running.wait().await.unwrap();
    });
}
