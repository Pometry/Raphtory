//! Validating graph paths, the one name a graph is known by, and what a validated folder
//! pinned to one version reports.

use super::{canonical_path, ExistingGraphFolder, PathValidationError, ValidGraphPaths, ValidPath};
use crate::{
    config::app_config::AppConfigBuilder,
    data::{Data, ReadHold},
    model::App,
    test_support::{hash_files, run_query, write_versions},
};
use parking_lot::Mutex;
use raphtory::{errors::InvalidPathReason, prelude::*};
use raphtory_api::core::storage::graph_folder::ROOT_RAPH_PATH;
use serde_json::Value;
use std::{
    fs::{self, File, FileTimes},
    os::unix::fs::symlink,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

fn data(work_dir: &Path) -> Data {
    let config = AppConfigBuilder::new().with_cache_read_only(true).build();
    Data::new(work_dir, &config, Default::default())
}

async fn validated(data: &Data, path: &str) -> Result<ExistingGraphFolder, PathValidationError> {
    ExistingGraphFolder::try_from(data.work_dir().read().await.into(), path)
}

/// A graph whose pointer is unreadable, or missing with no graph where it would default to,
/// is a graph that does not exist, not an internal error.
#[tokio::test]
async fn a_graph_whose_pointer_cannot_be_read_does_not_exist() {
    let tmp = tempfile::tempdir().unwrap();
    let data = data(tmp.path());
    write_versions(&tmp.path().join("g"), 1, 1);
    assert_eq!(validated(&data, "g").await.unwrap().version(), 1);

    let pointers = [
        ("not_json", Some("not json")),
        ("empty", Some("")),
        ("no_data_folder", Some(r#"{"path":"graph0"}"#)),
        ("missing", None),
    ];
    for (path, pointer) in pointers {
        let root = tmp.path().join(path);
        write_versions(&root, 1, 1);
        match pointer {
            Some(pointer) => fs::write(root.join(ROOT_RAPH_PATH), pointer).unwrap(),
            None => {
                // nothing at data0, where a missing pointer would lead
                fs::remove_file(root.join(ROOT_RAPH_PATH)).unwrap();
                fs::remove_dir_all(root.join("data0")).unwrap();
            }
        }
        let error = validated(&data, path).await.unwrap_err();
        assert!(
            matches!(&error, PathValidationError::GraphNotExistsError(p) if p == path),
            "{path}: {error:?}"
        );
    }
    // a pointer that is not a file
    let root = tmp.path().join("folder_pointer");
    write_versions(&root, 0, 0);
    fs::remove_file(root.join(ROOT_RAPH_PATH)).unwrap();
    fs::create_dir(root.join(ROOT_RAPH_PATH)).unwrap();
    let error = validated(&data, "folder_pointer").await.unwrap_err();
    assert!(
        matches!(error, PathValidationError::GraphNotExistsError(_)),
        "{error:?}"
    );
}

fn set_times(file: &Path, at: SystemTime) {
    let file = File::options().write(true).open(file).unwrap();
    let times = FileTimes::new().set_accessed(at).set_modified(at);
    file.set_times(times).unwrap();
}

fn millis(at: SystemTime) -> i64 {
    at.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Readers held on version 0 while 1 is active: a listing of the graph gives version 0's
/// timestamps, as it gives its counts.
// Fails today: lastUpdated and lastOpened read the metadata file of the version the pointer
// names, not of the version the listing is pinned to.
#[tokio::test]
async fn a_listing_held_on_an_old_version_gives_that_versions_timestamps() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("g");
    write_versions(&root, 1, 1);
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    let new = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    set_times(&root.join("data0/meta.json"), old);
    set_times(&root.join("data1/meta.json"), new);
    let data = data(tmp.path());
    data.work_dir().set_read_hold(|_, _| Some(ReadHold::At(0)));

    let held = validated(&data, "g").await.unwrap().served().unwrap();
    assert_eq!(held.version(), 0);
    let schema = App::create_schema().data(data.clone()).finish().unwrap();
    let query = r#"{ graphMetadata(path: "g") { nodeCount lastUpdated } }"#;
    let listed = run_query(&schema, query).await;
    assert!(listed.errors.is_empty(), "{:?}", listed.errors);
    let listed = listed.data.into_json().unwrap();
    let listed = &listed["graphMetadata"];
    assert_eq!(listed["nodeCount"], 10, "{listed}");
    assert_eq!(listed["lastUpdated"], millis(old), "{listed}");
    assert_eq!(held.last_updated().await.unwrap(), millis(old));
    // the namespace listing the same
    let listing = r#"{ root { graphs { list { nodeCount lastUpdated } } } }"#;
    let listing = run_query(&schema, listing).await;
    assert!(listing.errors.is_empty(), "{:?}", listing.errors);
    let listing = listing.data.into_json().unwrap();
    let listed = &listing["root"]["graphs"]["list"][0];
    assert_eq!(listed["nodeCount"], 10, "{listing}");
    assert_eq!(listed["lastUpdated"], millis(old), "{listing}");
}

/// A path validation refuses keeps its own spelling, so it never takes the name of a valid
/// graph: a request for `g/` is not served the cached `g`.
// Fails today: `g/`, `g/.` and `a/./b` are refused by validation since paths with a trailing
// slash or a `.` were rejected, but `canonical_path` still turns them into `g` and `a/b`, so a
// read of `g/` is served the graph `g` from the cache once `g` is cached.
#[tokio::test]
async fn a_path_that_fails_validation_never_takes_a_valid_graphs_name() {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().to_path_buf();
    for path in ["g", "a/b", "ns/deep/g"] {
        assert!(ValidPath::try_new(base.clone(), path).is_ok(), "{path}");
        assert_eq!(canonical_path(path), path);
    }
    let refused = [
        "g/", "g/.", "./g", "a/./b", "a//b", "a\\b", "../g", "/g", "a/../g", ".hidden", "a/.g",
    ];
    for path in refused {
        assert!(ValidPath::try_new(base.clone(), path).is_err(), "{path}");
    }

    write_versions(&tmp.path().join("g"), 0, 0);
    let data = data(tmp.path());
    assert!(validated(&data, "g/").await.is_err());
    drop(data.get_graph_for_test("g").await.unwrap());
    for path in ["g/", "g/."] {
        assert!(
            data.get_graph_for_test(path).await.is_err(),
            "{path} was served the cached g"
        );
    }
    let renamed: Vec<_> = refused
        .into_iter()
        .filter(|path| canonical_path(path) != *path)
        .collect();
    assert!(renamed.is_empty(), "renamed: {renamed:?}");
}

/// Why `path` is refused, if it is refused as an invalid path.
fn refused_because(base: &Path, path: &str) -> Option<InvalidPathReason> {
    match ValidPath::try_new(base.to_path_buf(), path) {
        Err(PathValidationError::InvalidPath { reason, .. }) => Some(reason),
        _ => None,
    }
}

/// A path that climbs out of the work dir, starts at the root, or passes through a symlink is
/// refused for reads and for new graphs, so no graph outside the work dir is served or written.
#[tokio::test]
async fn paths_out_of_the_work_dir_or_through_a_symlink_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let (work, outside) = (tmp.path().join("work"), tmp.path().join("outside"));
    fs::create_dir_all(&work).unwrap();
    write_versions(&outside.join("g"), 0, 0);
    write_versions(&work.join("inside"), 0, 0);
    symlink(outside.join("g"), work.join("link")).unwrap();
    symlink(&outside, work.join("ns_link")).unwrap();

    for path in ["../outside/g", "inside/../../outside/g", "a/../inside"] {
        let reason = refused_because(&work, path);
        assert!(
            matches!(reason, Some(InvalidPathReason::ParentDirNotAllowed)),
            "{path}: {reason:?}"
        );
    }
    let absolute = outside.join("g");
    for path in ["/g", absolute.to_str().unwrap()] {
        let reason = refused_because(&work, path);
        assert!(
            matches!(reason, Some(InvalidPathReason::RootNotAllowed)),
            "{path}: {reason:?}"
        );
    }
    for path in ["link", "ns_link/g", "ns_link/new"] {
        let reason = refused_because(&work, path);
        assert!(
            matches!(reason, Some(InvalidPathReason::SymlinkNotAllowed)),
            "{path}: {reason:?}"
        );
    }
    // the control: the graph inside is valid
    assert!(ValidPath::try_new(work.clone(), "inside").is_ok());

    let data = data(&work);
    let schema = App::create_schema().data(data.clone()).finish().unwrap();
    let before = hash_files(&outside);
    for path in [
        "link",
        "ns_link/g",
        "../outside/g",
        absolute.to_str().unwrap(),
    ] {
        let read = format!(r#"{{ graph(path: "{path}") {{ countNodes }} }}"#);
        let read = run_query(&schema, &read).await;
        assert!(!read.errors.is_empty(), "{path} was served");
        assert_eq!(
            read.data.into_json().unwrap()["graph"],
            Value::Null,
            "{path}"
        );
    }
    for path in ["ns_link/new", "../outside/new", "link/new"] {
        let create = format!(r#"mutation {{ newGraph(path: "{path}", graphType: EVENT) }}"#);
        let created = run_query(&schema, &create).await;
        assert!(!created.errors.is_empty(), "{path} was created");
    }
    let read = run_query(&schema, r#"{ graph(path: "inside") { countNodes } }"#).await;
    assert!(read.errors.is_empty(), "{:?}", read.errors);
    assert_eq!(hash_files(&outside), before);
    assert!(!outside.join("new").exists());
}

/// The node count of each graph a listing of the root gives, by path.
async fn listed_counts(schema: &async_graphql::dynamic::Schema) -> Vec<(String, Value)> {
    let listing = r#"{ root { graphs { list { path nodeCount } } } }"#;
    let listing = run_query(schema, listing).await;
    assert!(listing.errors.is_empty(), "{:?}", listing.errors);
    let listing = listing.data.into_json().unwrap();
    let list = listing["root"]["graphs"]["list"]
        .as_array()
        .unwrap()
        .clone();
    let counts = list.into_iter().map(|graph| {
        let path = graph["path"].as_str().unwrap().to_owned();
        (path, graph["nodeCount"].clone())
    });
    counts.collect()
}

/// The cached graph is version 1, with a node not yet in its metadata file, and readers are held
/// on version 0: the listing gives version 0's count from its file, never the cached graph's.
/// Held on version 1 the cached graph's count is given.
#[tokio::test]
async fn a_listing_uses_the_cached_graph_only_when_it_is_the_version_listed() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 1);
    let config = AppConfigBuilder::new().build();
    let data = Data::new(tmp.path(), &config, Default::default());
    let hold = Arc::new(Mutex::new(None));
    let holding = hold.clone();
    data.work_dir().set_read_hold(move |_, _| *holding.lock());
    let cached = data.get_graph_for_test("g").await.unwrap();
    assert_eq!(cached.folder().version(), 1);
    cached
        .graph()
        .add_node(5, 1000, NO_PROPS, None, None)
        .unwrap();
    let schema = App::create_schema().data(data.clone()).finish().unwrap();

    let g = |count: u64| vec![("g".to_owned(), Value::from(count))];
    assert_eq!(listed_counts(&schema).await, g(12));
    *hold.lock() = Some(ReadHold::At(1));
    assert_eq!(listed_counts(&schema).await, g(12));
    *hold.lock() = Some(ReadHold::At(0));
    assert_eq!(listed_counts(&schema).await, g(10));
    drop(cached);
}

/// Readers held on a version that is not on disk: the graph is left out of the listing, which
/// still lists the other graphs and is not an error.
#[tokio::test]
async fn a_graph_held_on_a_version_not_on_disk_is_left_out_of_the_listing() {
    let tmp = tempfile::tempdir().unwrap();
    write_versions(&tmp.path().join("g"), 1, 1);
    write_versions(&tmp.path().join("h"), 0, 0);
    let data = data(tmp.path());
    let hold = Arc::new(Mutex::new(None));
    let holding = hold.clone();
    data.work_dir()
        .set_read_hold(move |path, _| (path == "g").then(|| *holding.lock()).flatten());
    let schema = App::create_schema().data(data.clone()).finish().unwrap();
    let both = vec![
        ("g".to_owned(), Value::from(11)),
        ("h".to_owned(), Value::from(10)),
    ];
    assert_eq!(listed_counts(&schema).await, both);

    *hold.lock() = Some(ReadHold::At(7));
    let only_h = vec![("h".to_owned(), Value::from(10))];
    assert_eq!(listed_counts(&schema).await, only_h);
    *hold.lock() = Some(ReadHold::At(0));
    let g = &listed_counts(&schema).await[0];
    assert_eq!(g, &("g".to_owned(), Value::from(10)));
}
