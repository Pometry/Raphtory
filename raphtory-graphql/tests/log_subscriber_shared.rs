//! Its own test binary: it installs the process-wide log subscriber through Raphtory's installer.
mod common;

use common::{assert_serving, start_server, start_server_with, Warnings};
use raphtory_api::core::utils::logging::{install_global_logger, GlobalLogger};
use raphtory_graphql::config::app_config::AppConfigBuilder;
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
            .filter(|w| w.contains("stays in force"))
            .collect()
    };

    let (same_level, _same_dir) = start_server("info").await;
    assert!(about_logging().is_empty(), "{:?}", about_logging());

    let (other_level, _other_dir) = start_server("DEBUG").await;
    let said = about_logging();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("at log level INFO")
            && said[0].contains("its log level DEBUG")
            && !said[0].contains("tracing"),
        "{said:?}"
    );

    // nothing is exported: the host is never reached and /health makes no span
    let (traced, _traced_dir) = start_server_with(
        AppConfigBuilder::new()
            .with_tracing(true)
            .with_otlp_agent_host(Some("http://127.0.0.1:1".to_owned())),
    )
    .await;
    let said = about_logging();
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(
        said[1].contains("tracing config") && !said[1].contains("its log level"),
        "{said:?}"
    );

    assert_serving(&same_level).await;
    assert_serving(&other_level).await;
    assert_serving(&traced).await;
    same_level.stop().await;
    other_level.stop().await;
    traced.stop().await;
}
