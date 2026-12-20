//! Its own test binary: it installs the process-wide log subscriber.
use raphtory_api::core::utils::logging::{global_info_logger, install_global_logger, GlobalLogger};

#[test]
fn a_subscriber_set_up_by_the_logging_helpers_counts_as_raphtorys() {
    global_info_logger();
    global_info_logger();
    assert_eq!(
        install_global_logger(Some("DEBUG"), |base| base),
        GlobalLogger::Raphtory {
            log_level: Some("INFO".to_owned())
        }
    );
}
