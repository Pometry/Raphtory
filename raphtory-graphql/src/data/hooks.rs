//! Server extensions register callbacks once per work directory. Registering the same hook
//! twice fails startup and leaves the original callback in place. A standalone server can leave every hook unset.

use super::{retained_move::MoveRetention, Data, WorkDir};
use crate::GQLError;
use async_graphql::Context;
use raphtory_api::core::storage::graph_folder::{GraphFolder, GraphFolderError};
use std::{
    collections::BTreeSet,
    io,
    path::{Component, Path},
    sync::OnceLock,
};

/// Allocate the next version number for a graph root.
pub type VersionPicker = Box<dyn Fn(&Path) -> io::Result<u32> + Send + Sync>;

/// What a request is about to do to a graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphWrite {
    /// Add or change nodes, edges or properties.
    Update,
    /// Persist the current graph without creating a version.
    Flush,
    /// Whole-graph operations, including staging, activation and deletion.
    Other,
}

/// Why a write gate turned a write away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteRefused {
    /// This server does not take the write now.
    Elsewhere,
    /// A previous write to this graph has not committed yet.
    Busy,
    /// This kind of write is not available for this graph.
    Unsupported,
}

type WriteGate = Box<dyn Fn(&str, GraphWrite) -> Result<(), WriteRefused> + Send + Sync>;

/// An extension can hide a new graph or keep reads on a previously published version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadHold {
    /// Readers that name no version get this finished version.
    At(u32),
    /// The graph reads as if it did not exist.
    Hidden,
}

type ReadHoldFn = Box<dyn Fn(&str, u32) -> Option<ReadHold> + Send + Sync>;

type ReadGate = Box<dyn Fn(&str, u32) -> bool + Send + Sync>;

type OverwriteKeepFn = Box<dyn Fn(&str) -> io::Result<Option<u32>> + Send + Sync>;

type ServedObserver = Box<dyn Fn(&Context<'_>, &str, u32) + Send + Sync>;

/// Keep each callback independently installable. Extensions can register in any order.
#[derive(Default)]
pub(super) struct Hooks {
    version_picker: OnceLock<VersionPicker>,
    write_gate: OnceLock<WriteGate>,
    read_hold: OnceLock<ReadHoldFn>,
    read_gate: OnceLock<ReadGate>,
    overwrite_keep: OnceLock<OverwriteKeepFn>,
    move_retention: OnceLock<MoveRetention>,
    served_observer: OnceLock<ServedObserver>,
}

/// Gate and retention callbacks use a slash-separated graph key. This does
/// not validate the path or grant access to the filesystem.
pub fn graph_name(path: &str) -> String {
    let names = Path::new(path).components().filter_map(|c| match c {
        Component::Normal(name) => name.to_str(),
        _ => None,
    });
    names.collect::<Vec<_>>().join("/")
}

impl Data {
    /// Check admission without acquiring a graph claim or a directory lock.
    pub fn check_write(&self, path: &str, write: GraphWrite) -> Result<(), GQLError> {
        let Some(gate) = self.work_dir().hooks.write_gate.get() else {
            return Ok(());
        };
        gate(&graph_name(path), write).map_err(|refused| {
            let graph = path.to_owned();
            match refused {
                WriteRefused::Elsewhere => GQLError::WriteElsewhere { graph },
                WriteRefused::Busy => GQLError::WriteBusy { graph },
                WriteRefused::Unsupported => GQLError::WriteUnsupported { graph },
            }
        })
    }

    /// Report an accepted read using its original request path.
    pub(super) fn served(&self, ctx: &Context<'_>, path: &str, version: u32) {
        if let Some(observer) = self.work_dir().hooks.served_observer.get() {
            observer(ctx, path, version)
        }
    }
}

fn register<T>(slot: &OnceLock<T>, callback: T, name: &str) -> io::Result<()> {
    slot.set(callback).map_err(|_| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("graph hook {name} is already registered"),
        )
    })
}

impl WorkDir {
    pub(super) fn has_read_hold(&self) -> bool {
        self.hooks.read_hold.get().is_some()
    }

    pub(super) fn retains_overwrites(&self) -> bool {
        self.hooks.overwrite_keep.get().is_some()
    }

    pub(super) fn move_retention(&self) -> Option<&MoveRetention> {
        self.hooks.move_retention.get()
    }

    /// Allocate a version before creating a data folder. A failed allocation aborts the write.
    pub fn set_version_picker(
        &self,
        picker: impl Fn(&Path) -> io::Result<u32> + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(
            &self.hooks.version_picker,
            Box::new(picker),
            "version_picker",
        )
    }

    /// Check write admission after the caller has passed the permission check.
    pub fn set_write_gate(
        &self,
        gate: impl Fn(&str, GraphWrite) -> Result<(), WriteRefused> + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(&self.hooks.write_gate, Box::new(gate), "write_gate")
    }

    /// Choose the default version for readers while writes use the local active version.
    /// Returning [`ReadHold::Hidden`] hides even explicitly requested versions.
    /// Invalidate cached policy views via [`AuthorizationPolicy::on_graph_mutated`](crate::auth_policy::AuthorizationPolicy::on_graph_mutated) when this changes.
    pub fn set_read_hold(
        &self,
        hold: impl Fn(&str, u32) -> Option<ReadHold> + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(&self.hooks.read_hold, Box::new(hold), "read_hold")
    }

    /// Resolve the read policy using the canonical graph name.
    pub(crate) fn hold(&self, path: &str, active: u32) -> Option<ReadHold> {
        let hold = self.hooks.read_hold.get()?;
        hold(&graph_name(path), active)
    }

    /// Control explicit version reads. A denied version appears absent to the caller.
    pub fn set_read_gate(
        &self,
        gate: impl Fn(&str, u32) -> bool + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(&self.hooks.read_gate, Box::new(gate), "read_gate")
    }

    /// Whether a read may name `version` of the graph at `path`.
    pub fn reads(&self, path: &str, version: u32) -> bool {
        let gate = self.hooks.read_gate.get();
        gate.is_none_or(|gate| gate(&graph_name(path), version))
    }

    /// Validate a replacement before it starts and choose the retained version at completion.
    /// The callback runs under the work directory write lock and must never reacquire it.
    /// The retained version stays in `replaced.json` until [`Data::resolve_replaced`](super::Data::resolve_replaced).
    pub fn set_overwrite_keep(
        &self,
        keep: impl Fn(&str) -> io::Result<Option<u32>> + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(&self.hooks.overwrite_keep, Box::new(keep), "overwrite_keep")
    }

    /// Keep the source of a successful move until the extension deletes it. For a new
    /// destination, `prepare` gets its version for recovery. For overwrites it gets None.
    /// Return the complete set of source versions to move, including the active one.
    /// `retained` receives (source, destination) only after the grant succeeds. Both
    /// callbacks run under the directory write lock and must not re-enter the server.
    pub fn set_move_retention(
        &self,
        prepare: impl Fn(&str, &str, Option<u32>) -> io::Result<BTreeSet<u32>> + Send + Sync + 'static,
        retained: impl Fn(&str, &str) + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(
            &self.hooks.move_retention,
            MoveRetention {
                prepare: Box::new(prepare),
                retained: Box::new(retained),
            },
            "move_retention",
        )
    }

    /// Report the graph path and version to an observer scoped to the GraphQL request.
    pub fn set_served_observer(
        &self,
        observer: impl Fn(&Context<'_>, &str, u32) + Send + Sync + 'static,
    ) -> io::Result<()> {
        register(
            &self.hooks.served_observer,
            Box::new(observer),
            "served_observer",
        )
    }

    /// Return the version to retain until replacement recovery completes.
    pub(crate) fn overwrite_keeps(&self, path: &str) -> Result<Option<u32>, GraphFolderError> {
        match self.hooks.overwrite_keep.get() {
            Some(keep) => Ok(keep(&graph_name(path))?),
            None => Ok(None),
        }
    }

    /// Apply the extension’s allocation to the next swap. Without a picker, storage allocates locally.
    pub fn pick_version(&self, root: &Path) -> Result<(), GraphFolderError> {
        if let Some(picker) = self.hooks.version_picker.get() {
            GraphFolder::from(root).swap_at(picker(root)?)?;
        }
        Ok(())
    }
}
