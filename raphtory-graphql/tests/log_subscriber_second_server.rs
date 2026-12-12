//! Its own test binary: the first server installs the process-wide log subscriber.
mod common;

use common::{assert_serving, start_server};
use raphtory_api::core::utils::logging::{install_global_logger, GlobalLogger};

#[tokio::test]
async fn a_second_server_in_one_process_starts_under_the_first_servers_logging() {
    let (first, _first_dir) = start_server("DEBUG").await;
    let (second, _second_dir) = start_server("WARN").await;
    assert_serving(&first).await;
    assert_serving(&second).await;
    assert_eq!(
        install_global_logger("TRACE", tracing_subscriber::registry()),
        GlobalLogger::Raphtory {
            log_level: "DEBUG".to_owned()
        }
    );
    first.stop().await;
    second.stop().await;
}
