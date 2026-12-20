//! A swap asked for while a delete or an overwrite holds the graph's stage claim.

use super::Data;
use crate::{config::app_config::AppConfigBuilder, test_support::write_versions};
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::GraphPaths;

/// A swap asked for while a delete or an overwrite holds the graph's stage claim is refused at
/// once, not waited for, and changes nothing; once the claim is let go the same swap is taken.
#[tokio::test]
async fn a_swap_while_a_delete_or_overwrite_holds_the_claim_is_refused_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());

    // what a delete or an overwrite holds while it replaces the graph
    let replacing = data.write_work_dir_replacing("g").await.unwrap();
    // a swap claims first, as the stage extension's does
    let refused = data.claim_stage("g").unwrap_err().to_string();
    assert!(refused.contains("stage already in progress"), "{refused}");
    assert_eq!(root.active_version().unwrap(), 1);
    drop(replacing);

    let _claim = data.claim_stage("g").unwrap();
    data.set_active_version("g", 2).await.unwrap();
    assert_eq!(root.active_version().unwrap(), 2);
    let served = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(served.graph().count_nodes(), 12);
}
