//! Test-only pauses that hold the gap between two steps open, so a race in that gap happens
//! every time. A pause is set for one task, so other tests running at once are not held.

use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::Notify;

/// A gap between two steps of a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gap {
    /// A delete or overwrite has let go of the claim lock and not yet taken the graph out of
    /// the cache.
    ReplacingUnclaimed,
    /// A replace of a writable graph holds its cache entry and is about to prepare the new one.
    ReplacePreparing,
    /// An undo has taken the active graph out of the cache and not yet moved the pointer back.
    UndoEvicted,
    /// A read of an exact version found it active on disk and has not yet loaded it.
    ExactVersionActive,
    /// A write handle is loaded, before the request resolves any nested read.
    WriteHandleLoaded,
}

/// Holds the task it is set for at one gap, the first time it gets there, until let go.
pub(crate) struct Pause {
    gap: Gap,
    used: AtomicBool,
    reached: Notify,
    go: Notify,
}

tokio::task_local! {
    static PAUSE: Arc<Pause>;
}

impl Pause {
    pub(crate) fn at(gap: Gap) -> Arc<Self> {
        Arc::new(Self {
            gap,
            used: AtomicBool::new(false),
            reached: Notify::new(),
            go: Notify::new(),
        })
    }

    /// Runs `future` with this pause set.
    pub(crate) async fn run<F: Future>(self: Arc<Self>, future: F) -> F::Output {
        PAUSE.scope(self, future).await
    }

    /// Returns once the task is held at the gap.
    pub(crate) async fn reached(&self) {
        self.reached.notified().await
    }

    /// Lets the held task go on.
    pub(crate) fn go(&self) {
        self.go.notify_one()
    }
}

/// Waits here if the running task has a pause set at `gap` that has not held it yet.
pub(crate) async fn at(gap: Gap) {
    let Ok(pause) = PAUSE.try_with(Arc::clone) else {
        return;
    };
    if pause.gap == gap && !pause.used.swap(true, Ordering::AcqRel) {
        pause.reached.notify_one();
        pause.go.notified().await;
    }
}

/// The lines of `source` that name a pause without `#[cfg(test)]` on the line before.
fn ungated_pause_lines(source: &str) -> Vec<&str> {
    let names = ["mod pause;", "use pause", "pause::", "Gap::"];
    let mut previous = "";
    let mut found = Vec::new();
    for line in source.lines() {
        if names.iter().any(|name| line.contains(name)) && previous.trim() != "#[cfg(test)]" {
            found.push(line);
        }
        if !line.trim().is_empty() {
            previous = line;
        }
    }
    found
}

/// The race pauses are in test builds only: the data module declares this module, and reaches
/// each pause, under `#[cfg(test)]`, so a production build holds no task at any gap.
#[test]
fn every_pause_of_the_data_module_is_in_test_builds_only() {
    let ungated = ungated_pause_lines(include_str!("../data.rs"));
    assert!(ungated.is_empty(), "{ungated:?}");
    let gated = include_str!("../data.rs")
        .matches("pause::at(Gap::")
        .count();
    assert!(gated >= 4, "the pauses were not found: {gated}");
    // the check finds a pause left in a production build
    let ungated =
        "#[cfg(test)]\nmod pause;\nfn f() {\n    pause::at(Gap::ReplacePreparing).await;\n}";
    let found = ungated_pause_lines(ungated);
    assert_eq!(found, ["    pause::at(Gap::ReplacePreparing).await;"]);
}
