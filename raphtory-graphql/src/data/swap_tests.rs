//! Swaps of the active version as they meet reads, each other, a crash, and an overwrite whose
//! keep hook changes its answer.

use super::{
    data_tests::overwrite,
    pause::{Gap, Pause},
    Data,
};
use crate::{
    config::app_config::AppConfigBuilder,
    test_support::{graph_with_nodes, write_versions},
};
use raphtory::prelude::GraphViewOps;
use raphtory_api::core::storage::graph_folder::{GraphPaths, DIRTY_PATH};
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
    data.set_active_version("g", 2).await.unwrap();
    loading.go();

    assert_eq!(read.await.unwrap(), (1, 11));
    let active = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(
        (active.folder().version(), active.graph().count_nodes()),
        (2, 12)
    );
    assert!(data.inner.cache.get_version("g", 1).is_some());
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
                tokio::spawn(async move { data.set_active_version("g", version).await })
            });
            for swap in swaps.collect::<Vec<_>>() {
                swap.await.unwrap().unwrap();
            }
            let cached = data.get_graph_for_test("g").await.unwrap();
            let served = cached.folder().version();
            assert_eq!(root.active_version().unwrap(), served, "round {round}");
            assert_eq!(cached.graph().count_nodes(), 10 + served as usize);
        }
    }
}

/// A crash mid-swap leaves the old pointer or the new one, never part of one: a pointer write
/// cut short before its rename leaves only a temporary file, and a swap that renamed it is
/// served after a restart, the cache being in memory only.
#[tokio::test]
async fn a_swap_cut_short_by_a_crash_leaves_one_whole_pointer() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 2, 1);
    let served = |data: Data| async move {
        let graph = data.get_graph_for_test("g").await.unwrap();
        (graph.folder().version(), graph.graph().count_nodes())
    };

    // the swap to 2 renamed its pointer, then the process died
    let before = data(tmp.path(), true);
    before.set_active_version("g", 2).await.unwrap();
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

    // a swap to 0 died writing its temporary pointer, before the rename
    fs::write(root.join(".tmpcut01"), r#"{"path":"da"#).unwrap();
    let after = data(tmp.path(), true);
    assert_eq!(root.active_version().unwrap(), 2);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert_eq!(served(after.clone()).await, (2, 12));
    after.set_active_version("g", 0).await.unwrap();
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
        });

    let work_dir = data.work_dir().write().await;
    let folder = work_dir.validate_path_for_insert("g", true).unwrap();
    let refused = data.insert_graph(folder, graph_with_nodes(20).into()).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("the kept version moved"), "{error}");
    assert_eq!(asked.load(Ordering::Acquire), 2);

    let built = root.join("data3");
    assert!(built.is_dir());
    let dirty = fs::read_to_string(root.join(DIRTY_PATH)).unwrap();
    assert!(dirty.contains("data3"), "{dirty}");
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
