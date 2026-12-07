//! A server plugin outside this crate runs the write gate before it writes.
use raphtory_graphql::{
    config::app_config::AppConfigBuilder,
    data::{Data, GraphWrite, WriteRefused},
    GQLError,
};

#[tokio::test]
async fn a_plugin_can_run_the_write_gate() {
    let tmp = tempfile::tempdir().unwrap();
    let data = Data::new(
        tmp.path(),
        &AppConfigBuilder::new().build(),
        Default::default(),
    );
    assert!(data.check_write("g", GraphWrite::Update).is_ok());
    data.work_dir()
        .set_write_gate(|_, _| Err(WriteRefused::Elsewhere));
    assert!(matches!(
        data.check_write("g", GraphWrite::Update),
        Err(GQLError::WriteElsewhere { graph }) if graph == "g"
    ));
}
