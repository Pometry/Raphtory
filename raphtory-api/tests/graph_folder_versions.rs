//! Graph folders with numbered versions as they are found on disk: written by an earlier build,
//! left by a crash, picked a number by a server extension, or zipped.
use raphtory_api::core::storage::graph_folder::{
    parse_path_pointer, GraphFolder, GraphFolderError, GraphPaths, Raph, DATA_PATH, DIRTY_PATH,
    ROOT_RAPH_PATH,
};
use std::{
    fs::{self, File},
    path::Path,
};
use tempfile::TempDir;

/// What an earlier build writes for one version: `data{version}/meta.json` naming `graph0`,
/// without the fields added since, and an empty `graph0`.
fn write_version(root: &Path, version: u32, nodes: usize) {
    let data = root.join(format!("data{version}"));
    fs::create_dir_all(data.join("graph0")).unwrap();
    let meta = format!(
        r#"{{"path":"graph0","meta":{{"node_count":{nodes},"edge_count":0,"graph_type":"EventGraph","is_diskgraph":false}}}}"#
    );
    fs::write(data.join("meta.json"), meta).unwrap();
}

/// A graph folder as an earlier build leaves it: versions 0 and 1 (with 10 and 11 nodes), the
/// pointer written in place naming 1, and none of the files added since.
fn written_by_an_earlier_build() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_version(dir.path(), 0, 10);
    write_version(dir.path(), 1, 11);
    fs::write(dir.path().join(ROOT_RAPH_PATH), r#"{"path":"data1"}"#).unwrap();
    dir
}

fn names(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// A folder an earlier build wrote opens unchanged: its versions, the active one and its
/// metadata are read, nothing is kept from an overwrite, any version can be made active, and an
/// overwrite leaves the layout it had.
#[test]
fn a_folder_written_by_an_earlier_build_opens_unchanged() {
    let dir = written_by_an_earlier_build();
    let root = dir.path();
    assert_eq!(root.active_version().unwrap(), 1);
    assert_eq!(root.all_versions().unwrap(), [0, 1]);
    assert!(root.replaced().unwrap().is_none());
    let pinned = GraphFolder::from(root).at_version(0);
    assert_eq!(pinned.read_graph_meta().unwrap().meta.node_count, 10);
    assert_eq!(root.read_graph_meta().unwrap().meta.node_count, 11);
    assert_eq!(root.read_graph_meta().unwrap().src_version, None);

    root.set_active_version(0).unwrap();
    assert_eq!(root.active_version().unwrap(), 0);
    assert_eq!(names(root), ["data0", "data1", "raph.json"]);

    let overwrite = GraphFolder::from(root).init_swap().unwrap();
    write_version(root, 2, 20);
    overwrite.finish(true).unwrap();
    assert_eq!(root.active_version().unwrap(), 2);
    assert_eq!(names(root), ["data2", "raph.json"]);
}

/// A removal cut short leaves its folder renamed aside. An older build lists versions by every
/// `data*` folder and fails on one it cannot parse, so nothing it reads as a version may be left
/// that is not one.
// Fails today: the folder is left as `data0.removing`, which an older build cannot parse, so
// after a downgrade it cannot list the graph's versions.
#[test]
fn a_removal_cut_short_leaves_nothing_an_older_build_misreads() {
    let dir = written_by_an_earlier_build();
    let root = dir.path();
    // what a crash between the rename and the removal leaves
    fs::rename(root.join("data0"), root.join("data0.removing")).unwrap();
    assert_eq!(root.all_versions().unwrap(), [1]);

    let misread: Vec<String> = names(root)
        .into_iter()
        .filter(|name| name.starts_with(DATA_PATH))
        .filter(|name| parse_path_pointer(name, DATA_PATH).is_err())
        .collect();
    assert!(misread.is_empty(), "an older build cannot list {misread:?}");
}

/// What a removal cut short left goes once the graph is opened and used again, even if no other
/// version of it is ever removed.
// Fails today: `data0.removing` stays on disk until another version of the same graph is removed,
// which may never happen, holding the whole old version's space.
#[test]
fn what_a_removal_cut_short_left_does_not_stay_for_good() {
    let dir = written_by_an_earlier_build();
    let root = dir.path();
    fs::rename(root.join("data0"), root.join("data0.removing")).unwrap();
    File::create(root.join("data0.removing/graph0/segment")).unwrap();

    // opened again after the crash, staged and swapped, nothing removed
    let folder = GraphFolder::from(root);
    assert_eq!(folder.all_versions().unwrap(), [1]);
    let staged = folder.clone().init_swap().unwrap();
    write_version(root, 2, 12);
    staged.finish_inactive().unwrap();
    folder.set_active_version(2).unwrap();
    folder.set_active_version(1).unwrap();
    assert_eq!(folder.all_versions().unwrap(), [1, 2]);
    assert!(!root.join("data0.removing").exists(), "{:?}", names(root));
}

/// A zip file pinned to a version is read at that version, like a folder.
// Fails today: reading a zip's metadata ignores the pin and follows the zip's own pointer.
#[test]
fn a_pinned_zip_reads_its_pinned_version() {
    let dir = written_by_an_earlier_build();
    let zipped = tempfile::tempdir().unwrap();
    let zip = zipped.path().join("g.zip");
    let file = File::create(&zip).unwrap();
    GraphFolder::from(dir.path()).zip_from_folder(file).unwrap();
    let folder = GraphFolder::from(&zip);
    assert!(folder.is_zip());
    assert_eq!(folder.all_versions().unwrap(), [0, 1]);
    assert_eq!(folder.read_graph_meta().unwrap().meta.node_count, 11);

    let pinned = folder.at_version(0);
    match pinned.read_graph_meta() {
        Ok(meta) => assert_eq!(meta.meta.node_count, 10, "version 1 was read for 0"),
        Err(error) => panic!("version 0 of the zip was not read: {error}"),
    }
}

/// The number an extension picks is the one an interrupted swap was writing: that swap's folder
/// is cleared and reused, as `init_swap` would after a crash.
// Fails today: `swap_at` refuses the number because the interrupted swap's folder exists.
#[test]
fn a_picked_number_that_an_interrupted_swap_used_is_cleared_and_reused() {
    let dir = written_by_an_earlier_build();
    let root = dir.path();
    // a swap to 2 cut short before it finished
    Raph::from_version(2).write(&root.join(DIRTY_PATH)).unwrap();
    write_version(root, 2, 99);
    File::create(root.join("data2/graph0/partial")).unwrap();
    assert_eq!(root.all_versions().unwrap(), [0, 1]);

    let folder = GraphFolder::from(root);
    let picked = folder.swap_at(2);
    assert!(picked.is_ok(), "the picked number was refused: {picked:?}");
    let swap = folder.clone().init_swap().unwrap();
    assert!(!root.join("data2/graph0/partial").exists());
    write_version(root, 2, 12);
    swap.finish(false).unwrap();
    assert_eq!(root.active_version().unwrap(), 2);
    assert_eq!(root.all_versions().unwrap(), [0, 1, 2]);
    assert_eq!(root.read_graph_meta().unwrap().meta.node_count, 12);
}

/// A number is picked and the write then never starts: the marker names a folder that does not
/// exist. The graph is served as before, and the next swap reuses that number or, given another,
/// replaces it.
#[test]
fn a_picked_number_whose_write_never_started_is_reused_or_replaced() {
    for next in [None, Some(6)] {
        let dir = written_by_an_earlier_build();
        let root = dir.path();
        let folder = GraphFolder::from(root);
        folder.swap_at(5).unwrap();
        assert!(!root.join("data5").exists());
        assert_eq!(root.active_version().unwrap(), 1);
        assert_eq!(root.all_versions().unwrap(), [0, 1]);
        assert!(matches!(
            root.check_version(5),
            Err(GraphFolderError::VersionInProgress(5))
        ));
        root.set_active_version(0).unwrap();
        assert_eq!(root.read_graph_meta().unwrap().meta.node_count, 10);

        if let Some(next) = next {
            folder.swap_at(next).unwrap();
        }
        let swap = folder.clone().init_swap().unwrap();
        let version = next.unwrap_or(5);
        write_version(root, version, 15);
        swap.finish(false).unwrap();
        assert_eq!(root.active_version().unwrap(), version);
        assert_eq!(root.all_versions().unwrap(), [0, 1, version]);
        assert!(!root.join(DIRTY_PATH).exists());
        assert!(next.is_none() || !root.join("data5").exists());
    }
}
