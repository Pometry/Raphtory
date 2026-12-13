//! Its own test binary: it runs itself as a child process, which installs the log subscriber.
mod common;

use common::start_server;
use raphtory_api::core::utils::logging::global_error_logger;
use std::process::Command;

const CHILD: &str = "RAPHTORY_LOG_FILTERED_CHILD";
const TEST: &str = "a_warning_the_logging_in_force_filters_out_goes_to_stderr";

#[tokio::test]
async fn a_warning_the_logging_in_force_filters_out_goes_to_stderr() {
    if std::env::var_os(CHILD).is_some() {
        global_error_logger();
        let (server, _work_dir) = start_server("DEBUG").await;
        server.stop().await;
        return;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{stderr}");
    assert!(
        stderr.contains("at log level ERROR") && stderr.contains("log level DEBUG"),
        "{stderr}"
    );
}
