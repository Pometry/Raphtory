use raphtory::{
    db::graph::assertions::assert_graph_equal,
    prelude::*,
    serialise::{metadata::replace_graph_in_folder, StableDecode},
};
use raphtory_api::core::storage::graph_folder::{
    sync_dir, GraphFolder, GraphFolderError, GraphPaths, Raph, DIRTY_PATH, ROOT_RAPH_PATH,
};
use std::fs;

#[test]
fn graph_folder_sync_dir() {
    let dir = tempfile::TempDir::new().unwrap();
    Raph::from_version(0)
        .write(&dir.path().join(ROOT_RAPH_PATH))
        .unwrap();
    sync_dir(dir.path()).unwrap();
    #[cfg(unix)]
    assert!(sync_dir(&dir.path().join("missing")).is_err());
}

#[test]
fn zip_from_folder() {
    let graph = Graph::new();
    graph.add_node(0, 0, NO_PROPS, None, None).unwrap();
    graph.add_node(1, 1, NO_PROPS, None, None).unwrap();
    graph.add_edge(0, 0, 1, NO_PROPS, None).unwrap();

    // Create a regular folder and encode the graph
    let temp_folder = tempfile::TempDir::new().unwrap();
    let initial_folder = GraphFolder::from(temp_folder.path().join("initial"));
    graph.encode(&initial_folder).unwrap();

    assert!(initial_folder.graph_path().unwrap().exists());
    assert!(initial_folder.graph_meta_path().unwrap().exists());

    // Create a zip file from the folder
    let output_zip_path = temp_folder.path().join("output.zip");
    let output_zip_file = std::fs::File::create(&output_zip_path).unwrap();
    initial_folder.zip_from_folder(output_zip_file).unwrap();

    assert!(output_zip_path.exists());

    // Verify the output zip contains the same graph
    let zip_folder = GraphFolder::new_as_zip(&output_zip_path);
    let decoded_graph = Graph::decode(&zip_folder).unwrap();

    assert_graph_equal(&graph, &decoded_graph);
}

#[test]
fn zip_from_zip() {
    let graph = Graph::new();
    graph.add_node(0, 0, NO_PROPS, None, None).unwrap();
    graph.add_node(1, 1, NO_PROPS, None, None).unwrap();
    graph.add_edge(0, 0, 1, NO_PROPS, None).unwrap();

    // Create an initial zip file
    let temp_folder = tempfile::TempDir::new().unwrap();
    let initial_zip_path = temp_folder.path().join("initial.zip");
    let initial_folder = GraphFolder::new_as_zip(&initial_zip_path);
    graph.encode(&initial_folder).unwrap();

    assert!(initial_zip_path.exists());

    // Create a new zip file from the existing zip
    let output_zip_path = temp_folder.path().join("output.zip");
    let output_zip_file = std::fs::File::create(&output_zip_path).unwrap();
    initial_folder.zip_from_folder(output_zip_file).unwrap();

    assert!(output_zip_path.exists());

    // Verify zip file sizes
    let initial_size = std::fs::metadata(&initial_zip_path).unwrap().len();
    let output_size = std::fs::metadata(&output_zip_path).unwrap().len();
    assert_eq!(initial_size, output_size);

    // Verify the output zip contains the same graph
    let zip_folder = GraphFolder::new_as_zip(&output_zip_path);
    let decoded_graph = Graph::decode(&zip_folder).unwrap();

    assert_graph_equal(&graph, &decoded_graph);
}

#[test]
fn unzip_to_folder() {
    let graph = Graph::new();

    graph
        .add_edge(0, 0, 1, [("test prop 1", Prop::map(NO_PROPS))], None)
        .unwrap();
    graph
        .add_edge(
            1,
            2,
            3,
            [("test prop 1", Prop::map([("key", "value")]))],
            Some("layer_a"),
        )
        .unwrap();
    graph
        .add_edge(2, 3, 4, [("test prop 2", "value")], Some("layer_b"))
        .unwrap();
    graph
        .add_edge(3, 1, 4, [("test prop 3", 10.0)], None)
        .unwrap();
    graph
        .add_edge(4, 1, 3, [("test prop 4", true)], None)
        .unwrap();

    graph
        .node(1)
        .unwrap()
        .add_updates(5, [("test node prop", 5i32)], None)
        .unwrap();

    let temp_folder = tempfile::TempDir::new().unwrap();
    let folder = temp_folder.path().join("graph");
    let graph_folder = GraphFolder::from(&folder);

    graph.encode(&graph_folder).unwrap();
    assert!(graph_folder.graph_path().unwrap().exists());

    // Zip the folder
    let mut zip_bytes = Vec::new();
    let cursor = std::io::Cursor::new(&mut zip_bytes);
    graph_folder.zip_from_folder(cursor).unwrap();

    // Unzip to a new folder
    let folder = temp_folder.path().join("unzip");
    let unzip_folder = GraphFolder::from(&folder);
    let cursor = std::io::Cursor::new(&zip_bytes);
    unzip_folder.unzip_to_folder(cursor).unwrap();

    // Verify the extracted folder has the same structure
    assert!(unzip_folder.graph_path().unwrap().exists());
    assert!(unzip_folder.graph_meta_path().unwrap().exists());

    // Verify the extracted graph is the same as the original
    let extracted_graph = Graph::decode(&unzip_folder).unwrap();
    assert_graph_equal(&graph, &extracted_graph);
}

#[test]
fn init_write_renames_dirty_to_raph() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = GraphFolder::from(tmp.path());

    let writeable = folder.clone().init_write().unwrap();
    assert_eq!(writeable.relative_data_path().unwrap(), "data0");
    assert_eq!(tmp.path().join(DIRTY_PATH).exists(), true);
    assert_eq!(tmp.path().join(ROOT_RAPH_PATH).exists(), false);

    writeable.finish(true).unwrap();

    assert_eq!(tmp.path().join("data0").is_dir(), true);
    assert_eq!(tmp.path().join(DIRTY_PATH).exists(), false);
    assert_eq!(tmp.path().join(ROOT_RAPH_PATH).exists(), true);
    assert_eq!(folder.active_version().unwrap(), 0);
}

#[test]
fn finish_with_cleanup_removes_every_old_version() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = GraphFolder::from(tmp.path());
    folder.init().unwrap();
    for _ in 0..2 {
        folder.clone().init_swap().unwrap().finish(false).unwrap();
    }
    folder.clone().init_swap().unwrap().finish(true).unwrap();
    assert_eq!(folder.all_versions().unwrap(), vec![3]);
    assert_eq!(folder.active_version().unwrap(), 3);
}

#[test]
fn swap_at_numbers_the_next_swap() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = GraphFolder::from(tmp.path());
    folder.init().unwrap();

    folder.swap_at(5).unwrap();
    let writeable = folder.clone().init_swap().unwrap();
    assert_eq!(writeable.relative_data_path().unwrap(), "data5");
    assert_eq!(folder.all_versions().unwrap(), vec![0]);

    // That swap is never finished: the next one takes its own number and clears it.
    folder.swap_at(8).unwrap();
    assert!(!tmp.path().join("data5").exists());
    folder.clone().init_swap().unwrap().finish(false).unwrap();
    assert_eq!(folder.all_versions().unwrap(), vec![0, 8]);
    assert_eq!(folder.active_version().unwrap(), 8);

    assert!(matches!(
        folder.swap_at(8),
        Err(GraphFolderError::NonEmptyGraphFolder(_))
    ));
    assert!(!tmp.path().join(DIRTY_PATH).exists());
    let writeable = folder.clone().init_swap().unwrap();
    assert_eq!(writeable.relative_data_path().unwrap(), "data9");
}

#[test]
fn init_swap_creates_next_version() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = GraphFolder::from(tmp.path());
    folder.init().unwrap(); // Create version 0

    let writeable = folder.clone().init_swap().unwrap();
    assert_eq!(writeable.relative_data_path().unwrap(), "data1");
    assert_eq!(tmp.path().join(DIRTY_PATH).exists(), true);
    assert_eq!(folder.all_versions().unwrap().contains(&0), true);
    assert_eq!(
        folder.all_versions().unwrap().contains(&1),
        false,
        "data dir in dirty.json is not a complete version"
    );

    // Cannot set active version to a version that is in progress.
    assert!(matches!(
        folder.set_active_version(1),
        Err(GraphFolderError::VersionInProgress(1))
    ));

    writeable.finish(false).unwrap(); // Atomically promote dirty -> raph.

    assert_eq!(tmp.path().join("data1").is_dir(), true);
    assert_eq!(tmp.path().join(DIRTY_PATH).exists(), false);
    assert_eq!(folder.active_version().unwrap(), 1);
    assert_eq!(folder.all_versions().unwrap().contains(&0), true);
    assert_eq!(folder.all_versions().unwrap().contains(&1), true);
}

#[test]
fn all_versions_skips_unparsable_data_folders() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    for dir in ["data0", "data1", "data2.partial", "dataX"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    Raph::from_version(0)
        .write(&root.join(ROOT_RAPH_PATH))
        .unwrap();
    let zip_path = tmp.path().join("g.zip");
    GraphFolder::from(&root)
        .zip_from_folder(fs::File::create(&zip_path).unwrap())
        .unwrap();
    // A file is never a version, even with a version's name.
    fs::write(root.join("data3"), "").unwrap();

    let folder = GraphFolder::from(&root);
    assert_eq!(folder.all_versions().unwrap(), [0, 1]);
    folder.set_active_version(1).unwrap();
    assert!(matches!(
        folder.set_active_version(2),
        Err(GraphFolderError::VersionNotFound(2))
    ));

    assert_eq!(
        GraphFolder::new_as_zip(&zip_path).all_versions().unwrap(),
        [0, 1]
    );
}

fn graph_with_nodes(count: u64) -> Graph {
    let graph = Graph::new();
    for node in 0..count {
        graph.add_node(0, node, NO_PROPS, None, None).unwrap();
    }
    graph
}

#[test]
fn pinned_folder_resolves_to_its_version() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    graph_with_nodes(10).encode(&root).unwrap();
    let writeable = GraphFolder::from(&root).init_swap().unwrap();
    replace_graph_in_folder(&writeable.data_path().unwrap(), graph_with_nodes(11)).unwrap();
    writeable.finish(false).unwrap();

    let pinned = GraphFolder::from(&root).at_version(0);
    let data0 = root.join("data0");
    assert_eq!(pinned.data_path().unwrap().as_ref(), data0);
    assert!(pinned.graph_path().unwrap().starts_with(&data0));
    assert!(pinned.vectors_path().unwrap().starts_with(&data0));
    assert_eq!(pinned.read_graph_meta().unwrap().meta.node_count, 10);
    assert_eq!(pinned.active_version().unwrap(), 0);
    assert_eq!(Graph::decode(&pinned).unwrap().count_nodes(), 10);

    let unpinned = GraphFolder::from(&root);
    assert_eq!(unpinned.active_version().unwrap(), 1);
    assert_eq!(pinned.root().active_version().unwrap(), 1);
    assert_eq!(unpinned.read_graph_meta().unwrap().meta.node_count, 11);
}

#[test]
fn check_version() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = GraphFolder::from(tmp.path());
    folder.init().unwrap();
    let _writeable = folder.clone().init_swap().unwrap();

    folder.check_version(0).unwrap();
    assert!(matches!(
        folder.check_version(1),
        Err(GraphFolderError::VersionInProgress(1))
    ));
    assert!(matches!(
        folder.check_version(5),
        Err(GraphFolderError::VersionNotFound(5))
    ));
}
