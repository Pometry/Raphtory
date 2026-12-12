//! Its own test binary: it installs the process-wide log subscriber through Raphtory's installer.
mod common;

use common::{assert_serving, start_server, Warnings};
use raphtory_api::core::utils::logging::{install_global_logger, GlobalLogger};
use tracing_subscriber::layer::SubscriberExt;

#[tokio::test]
async fn a_later_server_keeps_the_installed_logging_and_warns_only_when_its_own_differs() {
    let warnings = Warnings::default();
    let installed = install_global_logger(
        "INFO",
        tracing_subscriber::registry().with(warnings.clone()),
    );
    assert_eq!(installed, GlobalLogger::Installed);

    let about_logging = || -> Vec<String> {
        let all = warnings.all();
        all.into_iter()
            .filter(|w| w.contains("log level"))
            .collect()
    };
    let (same_level, _same_dir) = start_server("info").await;
    assert!(about_logging().is_empty(), "{:?}", about_logging());

    let (other_level, _other_dir) = start_server("DEBUG").await;
    let said = about_logging();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("at log level INFO") && said[0].contains("log level DEBUG"),
        "{said:?}"
    );
    assert_serving(&same_level).await;
    assert_serving(&other_level).await;
    same_level.stop().await;
    other_level.stop().await;
}
