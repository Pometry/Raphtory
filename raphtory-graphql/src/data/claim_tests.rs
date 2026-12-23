//! A claim asked for while a delete or an overwrite holds the graph's.

use super::{data_tests::swap, Data};
use crate::{config::app_config::AppConfigBuilder, test_support::write_versions};
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::GraphPaths;

/// A claim asked for while a delete or an overwrite holds the graph's is refused at once, not
/// waited for; once that one is let go the claim is given and a swap under it is taken.
#[tokio::test]
async fn a_claim_while_a_delete_or_overwrite_holds_it_is_refused_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    let data = Data::new(tmp.path(), &config, Default::default());

    // what a delete or an overwrite holds while it replaces the graph
    let replacing = data.write_work_dir_replacing("g").await.unwrap();
    assert!(data.claim_graph("g").is_none());
    assert_eq!(root.active_version().unwrap(), 1);
    drop(replacing);

    let _claim = data.claim_graph("g").unwrap();
    swap(&data, "g", 2).await.unwrap();
    assert_eq!(root.active_version().unwrap(), 2);
    let served = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(served.graph().count_nodes(), 12);
}

#[tokio::test]
async fn transient_paths_leave_no_locks_and_waiters_keep_the_same_mutex() {
    use futures_util::FutureExt;
    use std::sync::Arc;
    let tmp = tempfile::tempdir().unwrap();
    let config = AppConfigBuilder::new().build();
    let data = Data::new(tmp.path(), &config, Default::default());
    let claim = data.claim_graph("held").unwrap();
    let lock = data.claim_lock("held");
    let mut waiting = Box::pin(lock.clone().lock_owned());
    assert!(waiting.as_mut().now_or_never().is_none());
    for i in 0..512 {
        let name = format!("missing-{i}");
        assert!(data.delete_graph(&name).await.is_err());
    }
    assert!(data.inner.replace_turns.paths.lock().is_empty());
    assert_eq!(data.inner.claims.paths.lock().len(), 1);
    drop(claim);
    assert!(Arc::ptr_eq(&lock, &data.claim_lock("held")));
    drop(lock);
    let guard = waiting.await;
    assert!(data.claim_graph("held").is_none());
    drop(guard);
    assert!(data.inner.claims.paths.lock().is_empty());
}
