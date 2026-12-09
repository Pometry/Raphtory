//! Validating graph paths, the one name a graph is known by, and what a validated folder
//! pinned to one version reports.

use super::{canonical_path, ExistingGraphFolder, PathValidationError, ValidGraphPaths, ValidPath};
use crate::{
    config::app_config::AppConfigBuilder,
    data::{Data, ReadHold},
    model::App,
    test_support::{run_query, write_versions},
};
use raphtory_api::core::storage::graph_folder::ROOT_RAPH_PATH;
use std::{
    fs::{self, File, FileTimes},
    path::Path,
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
