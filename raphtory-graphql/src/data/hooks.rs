//! Server extensions register callbacks once per work directory. The first registration
//! wins for each callback. A standalone server can leave every hook unset.

use super::{
    graph_name, Context, GraphFolder, GraphFolderError, GraphWrite, ReadHold, WorkDir, WriteRefused,
};
use std::{io, path::Path};

impl WorkDir {
    /// Allocate a version before creating a data folder. A failed allocation aborts the write.
    pub fn set_version_picker(
        &self,
        picker: impl Fn(&Path) -> io::Result<u32> + Send + Sync + 'static,
    ) {
        let _ = self.version_picker.set(Box::new(picker));
    }

    /// Check write admission after the caller has passed the permission check.
    pub fn set_write_gate(
        &self,
        gate: impl Fn(&str, GraphWrite) -> Result<(), WriteRefused> + Send + Sync + 'static,
    ) {
        let _ = self.write_gate.set(Box::new(gate));
    }

    /// Choose what an unversioned read sees while writes continue against the active graph.
    /// Invalidate cached policy views via [`AuthorizationPolicy::on_graph_mutated`](crate::auth_policy::AuthorizationPolicy::on_graph_mutated) when this changes.
    pub fn set_read_hold(
        &self,
        hold: impl Fn(&str, u32) -> Option<ReadHold> + Send + Sync + 'static,
    ) {
        let _ = self.read_hold.set(Box::new(hold));
    }

    /// Resolve the read policy using the canonical graph name.
    pub(crate) fn hold(&self, path: &str, active: u32) -> Option<ReadHold> {
        let hold = self.read_hold.get()?;
        hold(&graph_name(path), active)
    }

    /// Control explicit version reads. A denied version appears absent to the caller.
    pub fn set_read_gate(&self, gate: impl Fn(&str, u32) -> bool + Send + Sync + 'static) {
        let _ = self.read_gate.set(Box::new(gate));
    }

    /// Whether a read may name `version` of the graph at `path`.
    pub fn reads(&self, path: &str, version: u32) -> bool {
        let gate = self.read_gate.get();
        gate.is_none_or(|gate| gate(&graph_name(path), version))
    }

    /// Validate a replacement before it starts and choose the retained version at completion.
    /// The callback runs under the work directory write lock and must never reacquire it.
    /// The retained version stays in `replaced.json` until [`Data::resolve_replaced`](super::Data::resolve_replaced).
    pub fn set_overwrite_keep(
        &self,
        keep: impl Fn(&str) -> io::Result<Option<u32>> + Send + Sync + 'static,
    ) {
        let _ = self.overwrite_keep.set(Box::new(keep));
    }

    /// Keep the source of a successful move until the extension deletes it. For a new
    /// destination, `prepare` gets its version for recovery. For overwrites it gets None.
    /// Return the complete set of source versions to move, including the active one.
    /// `retained` receives (source, destination) only after the grant succeeds. Both
    /// callbacks run under the directory write lock and must not re-enter the server.
    pub fn set_move_retention(
        &self,
        prepare: impl Fn(&str, &str, Option<u32>) -> io::Result<std::collections::BTreeSet<u32>>
            + Send
            + Sync
            + 'static,
        retained: impl Fn(&str, &str) + Send + Sync + 'static,
    ) {
        let _ = self.move_retention.set(super::MoveRetention {
            prepare: Box::new(prepare),
            retained: Box::new(retained),
        });
    }

    /// Report the graph path and version to an observer scoped to the GraphQL request.
    pub fn set_served_observer(
        &self,
        observer: impl Fn(&Context<'_>, &str, u32) + Send + Sync + 'static,
    ) {
        let _ = self.served_observer.set(Box::new(observer));
    }

    /// Return the version to retain until replacement recovery completes.
    pub(crate) fn overwrite_keeps(&self, path: &str) -> Result<Option<u32>, GraphFolderError> {
        match self.overwrite_keep.get() {
            Some(keep) => Ok(keep(&graph_name(path))?),
            None => Ok(None),
        }
    }

    /// Apply the extension’s allocation to the next swap. Without a picker, storage allocates locally.
    pub fn pick_version(&self, root: &Path) -> Result<(), GraphFolderError> {
        if let Some(picker) = self.version_picker.get() {
            GraphFolder::from(root).swap_at(picker(root)?)?;
        }
        Ok(())
    }
}
