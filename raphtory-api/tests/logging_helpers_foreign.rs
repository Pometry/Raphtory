//! Its own test binary: other code installs the process-wide log subscriber first.
use raphtory_api::core::utils::logging::{
    global_info_logger, install_global_logger, sysout_debug, GlobalLogger,
};

#[test]
fn the_logging_helpers_leave_a_subscriber_raphtory_did_not_install_in_place() {
    tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
    global_info_logger();
    sysout_debug();
    assert_eq!(
        install_global_logger("INFO", tracing_subscriber::registry()),
        GlobalLogger::Foreign
    );
}
