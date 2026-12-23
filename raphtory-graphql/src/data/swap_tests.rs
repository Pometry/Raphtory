//! Swaps of the active version as they meet reads, each other, a crash, and an overwrite whose
//! keep hook changes its answer.

use super::{
    data_tests::{kept_on_overwrite, overwrite, swap},
    pause::{Gap, Pause},
    Data,
};
use crate::{
    config::app_config::AppConfigBuilder,
    test_support::{graph_with_nodes, write_versions},
};
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::{
    read_path_pointer, GraphPaths, DATA_PATH, DIRTY_PATH,
};
use std::{
    fs, io,
    path::Path,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

fn data(work_dir: &Path, read_only: bool) -> Data {
    let config = AppConfigBuilder::new()
        .with_cache_read_only(read_only)
        .with_cache_capacity(8)
        .build();
    Data::new(work_dir, &config, Default::default())
}

/// A read of exactly version 1 finds 1 active on disk, and a swap to 2 lands before it loads:
/// the read gets version 1, read as an old version, and 2 stays the active entry.
#[tokio::test]
async fn an_exact_version_swapped_out_while_it_loads_is_read_as_an_old_one() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 2, 1);
    let data = data(tmp.path(), true);

    let loading = Pause::at(Gap::ExactVersionActive);
    let read = tokio::spawn({
        let data = data.clone();
        loading.clone().run(async move {
            let graph = data.get_graph_version("g", Some(1)).await.unwrap();
            (graph.folder().version(), graph.graph().count_nodes())
        })
    });
    loading.reached().await;
    swap(&data, "g", 2).await.unwrap();
    loading.go();

    assert_eq!(read.await.unwrap(), (1, 11));
    let active = data.get_graph_unchecked("g").await.unwrap();
    assert_eq!(
        (active.folder().version(), active.graph().count_nodes()),
        (2, 12)
    );
    assert!(data.inner.cache.get_version("g", 1).is_some());
}

/// A caller can go away while a swap is about to move the pointer.
/// A cache miss must not reload the old version in that gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_swap_does_not_reopen_the_old_version_during_commit() {
    use std::time::Duration;
    use tokio::{sync::oneshot, time::timeout};

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let server = data(tmp.path(), true);
    let (started, committing) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let caller = tokio::spawn({
        let server = server.clone();
        async move {
            server
                .replace_graph_unchecked("g", async { Ok(None) }, move |root| {
                    started.send(()).unwrap();
                    paused.recv().unwrap();
                    Ok(root.set_active_version(2)?)
                })
                .await
        }
    });
    committing.await.unwrap();
    caller.abort();

    // Start a read before releasing the commit. It must see the new version
    // whether it completes here or only after the pointer moves.
    let mut read = std::pin::pin!(server.get_graph_unchecked("g"));
    let early = timeout(Duration::from_millis(100), &mut read).await;
    resume.send(()).unwrap();
    let _ = caller.await;
    let active = match early {
        Ok(graph) => graph,
        Err(_) => read.await,
    }
    .unwrap();
    assert_eq!(active.folder().version(), 2);
    assert_eq!(root.active_version().unwrap(), 2);
    let reopened = data(tmp.path(), true)
        .get_graph_unchecked("g")
        .await
        .unwrap();
    assert_eq!(reopened.graph().count_nodes(), active.graph().count_nodes());
}

/// Swaps racing each other end with the pointer on disk and the active entry in the cache on
/// the same version, for read-only and writable graphs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_swaps_leave_the_pointer_and_the_cache_on_one_version() {
    for read_only in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("g");
        write_versions(&root, 3, 0);
        let data = data(tmp.path(), read_only);
        for round in 0..30u32 {
            let swaps = (0..4).map(|n| {
                let data = data.clone();
                let version = (round + n) % 4;
                tokio::spawn(async move { swap(&data, "g", version).await })
            });
            for swap in swaps.collect::<Vec<_>>() {
                swap.await.unwrap().unwrap();
            }
            let cached = data.get_graph_unchecked("g").await.unwrap();
            let served = cached.folder().version();
            assert_eq!(root.active_version().unwrap(), served, "round {round}");
            assert_eq!(cached.graph().count_nodes(), 10 + served as usize);
        }
    }
}

#[tokio::test]
async fn reopening_uses_the_committed_pointer_and_ignores_partial_temp_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let served = |data: Data| async move {
        let graph = data.get_graph_unchecked("g").await.unwrap();
        (graph.folder().version(), graph.graph().count_nodes())
    };

    let before = data(tmp.path(), true);
    swap(&before, "g", 2).await.unwrap();
    let left: Vec<_> = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert!(
        left.iter()
            .all(|name| !name.to_string_lossy().starts_with(".tmp")),
        "a swap left {left:?}"
    );
    drop(before);
    assert_eq!(served(data(tmp.path(), true)).await, (2, 12));

    fs::write(root.join(".tmpcut01"), r#"{"path":"da"#).unwrap();
    let after = data(tmp.path(), true);
    assert_eq!(root.active_version().unwrap(), 2);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert_eq!(served(after.clone()).await, (2, 12));
    swap(&after, "g", 0).await.unwrap();
    assert_eq!(served(data(tmp.path(), true)).await, (0, 10));
}

/// The keep hook agrees as an overwrite starts and refuses as it finishes: the overwrite fails
/// with the hook's reason after building its data, the graph serves what it did, and the build
/// is left unlisted for the next overwrite, which clears it and finishes.
#[tokio::test]
async fn an_overwrite_refused_at_its_finish_leaves_its_build_to_the_next() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let data = data(tmp.path(), true);
    let asked = Arc::new(AtomicU32::new(0));
    let counted = asked.clone();
    data.work_dir()
        .set_overwrite_keep(move |_| match counted.fetch_add(1, Ordering::AcqRel) {
            0 => Ok(Some(1)),
            1 => Err(io::Error::other("the kept version moved")),
            _ => Ok(None),
        })
        .unwrap();

    let work_dir = data.work_dir().write().await;
    let folder = work_dir.validate_path_for_insert("g", true).unwrap();
    let refused = data.insert_graph(folder, graph_with_nodes(20).into()).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("the kept version moved"), "{error}");
    assert_eq!(asked.load(Ordering::Acquire), 2);

    let built = root.join("data3");
    assert!(built.is_dir());
    let dirty = read_path_pointer(&root, DIRTY_PATH, DATA_PATH).unwrap();
    assert_eq!(dirty.as_deref(), Some("data3"));
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert_eq!(root.active_version().unwrap(), 1);
    assert!(root.replaced().unwrap().is_none());
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(
        (read.folder().version(), read.graph().count_nodes()),
        (1, 11)
    );
    drop(read);

    overwrite(&data, "g", 30, false).await;
    assert_eq!(root.all_versions().unwrap(), [3]);
    assert!(!root.join(DIRTY_PATH).exists());
    let read = data.get_graph_version("g", None).await.unwrap();
    assert_eq!(
        (read.folder().version(), read.graph().count_nodes()),
        (3, 30)
    );
}

#[tokio::test]
async fn regression_cancelled_delete_still_waits_for_active_readers() {
    use tokio::time::{timeout, Duration};
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let server = data(tmp.path(), true);
    let reader = server.get_graph_unchecked("g").await.unwrap();
    let deleting = tokio::spawn({
        let server = server.clone();
        async move { server.delete_graph("g").await }
    });
    timeout(Duration::from_secs(5), async {
        while server.inner.cache.contains_key("g") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    deleting.abort();
    assert!(deleting.await.unwrap_err().is_cancelled());
    assert!(server.get_cached_graph("g").await.is_some());
    let retry = server.delete_graph("g");
    tokio::pin!(retry);
    assert!(timeout(Duration::from_millis(100), &mut retry)
        .await
        .is_err());
    assert_eq!(reader.graph().count_nodes(), 11);
    assert!(root.exists());
    drop(reader);
    timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap();
    assert!(!root.exists());
}

#[tokio::test]
async fn regression_failed_writable_prepare_keeps_unsaved_writes() {
    use raphtory::prelude::{AdditionOps, NO_PROPS};
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 2, 1);
    let server = data(tmp.path(), false);
    let graph = server.get_graph_unchecked("g").await.unwrap();
    graph.add_node(1, 99u64, NO_PROPS, None, None).unwrap();
    graph.set_dirty(true);
    let prepare = async { Err(crate::GQLError::InvalidFilter("refused".into())) };
    let result = server
        .replace_graph_unchecked("g", prepare, |_| panic!("unexpected commit"))
        .await;
    assert!(result.is_err());
    let cached = server.get_cached_graph("g").await.expect("old entry lost");
    assert!(cached.is_dirty());
    assert_eq!(cached.graph().count_nodes(), 12);
}
#[tokio::test]
async fn cleanup_defers_if_a_newly_selected_version_has_a_reader() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    let (server, _hold) = kept_on_overwrite(tmp.path());
    overwrite(&server, "g", 20, false).await;
    let pinned = server.get_graph_version("g", Some(2)).await.unwrap();
    let calls = AtomicU32::new(0);
    let resolve = server.resolve_replaced("g", 1, None, move |_| {
        if calls.fetch_add(1, Ordering::Relaxed) == 0 {
            vec![1]
        } else {
            vec![1, 2]
        }
    });
    assert!(!resolve.await.unwrap());
    assert!(root.join("data2").is_dir());
    assert!(root.replaced().unwrap().is_some());
    drop(pinned);
    assert!(server
        .resolve_replaced("g", 1, None, |_| vec![1, 2])
        .await
        .unwrap());
    assert_eq!(root.all_versions().unwrap(), [0, 3]);
}

#[test]
fn failed_writer_persistence_stays_dirty_for_retry_even_after_cancellation() {
    use futures_util::FutureExt;
    use raphtory::prelude::{AdditionOps, NO_PROPS};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        for cancel in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("g");
            write_versions(&root, 2, 1);
            let server = data(tmp.path(), true);
            server.set_writable("g", true);
            let writer = server.get_graph_unchecked("g").await.unwrap();
            writer.add_node(1, 99u64, NO_PROPS, None, None).unwrap();
            writer.set_dirty(true);
            drop(writer);
            server.set_writable("g", false);

            let current = root.join("data1");
            let saved = root.join(".saved");
            let prepare = async {
                // Fail the old writer's flush after folder validation.
                fs::rename(&current, &saved).unwrap();
                fs::write(&current, b"not a folder").unwrap();
                Ok(None)
            };
            let activate =
                server.replace_graph_unchecked("g", prepare, |_| panic!("unexpected commit"));
            if cancel {
                // Occupy the only worker so the caller is gone before persistence starts.
                let (resume, paused) = tokio::sync::oneshot::channel();
                let blocked = tokio::task::spawn_blocking(move || paused.blocking_recv());
                assert!(activate.now_or_never().is_none());
                resume.send(()).unwrap();
                blocked.await.unwrap().unwrap();
                tokio::task::spawn_blocking(|| ()).await.unwrap();
            } else {
                assert!(activate.await.is_err());
            }
            assert!(current.is_file());
            fs::remove_file(&current).unwrap();
            fs::rename(&saved, &current).unwrap();
            let cached = server.get_cached_graph("g").await.unwrap();
            assert!(cached.is_dirty());
            assert_eq!(cached.graph().count_nodes(), 12);
            drop(cached);
            server.replace_graph_with_version("g", 1).await.unwrap();
            let reopened = data(tmp.path(), true)
                .get_graph_unchecked("g")
                .await
                .unwrap();
            assert_eq!(reopened.graph().count_nodes(), 12);
        }
    });
}
