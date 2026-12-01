use super::node_ref::NodeStorageRef;
use crate::graph::variants::storage_variants3::StorageVariants3;
use raphtory_api::core::entities::{LayerId, VID};
use rayon::iter::ParallelIterator;
use storage::{
    api::time_index::{TimeWindow, WindowBitmaps},
    Extension, ReadLockedNodes,
};

#[derive(Debug)]
pub enum NodesStorageEntry<'a> {
    Mem(&'a ReadLockedNodes<Extension>),
    Unlocked(ReadLockedNodes<Extension>),
}

macro_rules! for_all_variants {
    ($value:expr, $pattern:pat => $result:expr) => {
        match $value {
            NodesStorageEntry::Mem($pattern) => StorageVariants3::Mem($result),
            NodesStorageEntry::Unlocked($pattern) => StorageVariants3::Unlocked($result),
        }
    };
}

impl<'a> NodesStorageEntry<'a> {
    pub fn node(&self, vid: VID) -> NodeStorageRef<'_> {
        match self {
            NodesStorageEntry::Mem(store) => store.node_ref(vid),
            NodesStorageEntry::Unlocked(store) => store.node_ref(vid),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            NodesStorageEntry::Mem(store) => store.len(),
            NodesStorageEntry::Unlocked(store) => store.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// The nodes in `window` over the selected `layers`, each segment answering for itself.
    pub fn window_rows<L: Iterator<Item = LayerId>>(
        &self,
        window: &TimeWindow,
        layers: impl Fn() -> L + Sync,
    ) -> WindowBitmaps {
        match self {
            NodesStorageEntry::Mem(store) => store.window_rows(window, layers),
            NodesStorageEntry::Unlocked(store) => store.window_rows(window, layers),
        }
    }

    pub fn par_iter(&self) -> impl ParallelIterator<Item = NodeStorageRef<'_>> {
        for_all_variants!(self, nodes => nodes.par_iter())
    }

    pub fn iter(&self) -> impl Iterator<Item = NodeStorageRef<'_>> {
        for_all_variants!(self, nodes => nodes.iter())
    }

    /// Returns a parallel iterator over nodes row groups
    /// the (usize) part is the row group not the segment
    pub fn row_groups_par_iter(
        &self,
    ) -> impl ParallelIterator<Item = (usize, impl Iterator<Item = VID> + '_)> {
        for_all_variants!(self, nodes => nodes.row_groups_par_iter())
    }
}
