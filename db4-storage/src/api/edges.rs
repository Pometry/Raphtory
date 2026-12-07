use crate::{
    LocalPOS,
    api::time_index::{TimeWindow, WindowRows},
    error::StorageError,
    segments::edge::segment::MemEdgeSegment,
    wal::LSN,
};
use parking_lot::{RwLockReadGuard, RwLockWriteGuard};
use raphtory_api::{
    ArcRwLockReadGuard, ArcRwLockWriteGuard,
    core::entities::{
        LayerId,
        edges::edge_ref::Dir,
        properties::{
            meta::Meta,
            prop::{Prop, PropRef},
            tprop::TPropOps,
        },
    },
};
use raphtory_core::{
    entities::{EID, LayerIds, VID, edges::edge_ref::EdgeRef},
    storage::timeindex::{EventTime, TimeIndexOps},
};
use rayon::iter::ParallelIterator;
use std::{
    fmt::Debug,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicU32},
};

pub trait EdgeSegmentOps: Send + Sync + Debug + 'static {
    type Extension;

    type Entry<'a>: EdgeEntryOps<'a>
    where
        Self: 'a;

    type ArcLockedSegment: LockedESegment;

    fn latest(&self) -> Option<EventTime>;
    fn earliest(&self) -> Option<EventTime>;

    /// Physical number of temporal rows in `layer_id`, one per write accepted.
    fn t_len(&self, layer_id: usize) -> usize;
    fn num_layers(&self) -> usize;
    // Persistent layer count, not used for up-to-date counts
    fn layer_count(&self, layer_id: LayerId) -> u32;

    fn load(
        segment_id: usize,
        max_page_len: u32,
        meta: Arc<Meta>,
        path: impl AsRef<Path>,
        ext: Self::Extension,
    ) -> Result<Self, StorageError>
    where
        Self: Sized;

    fn new(segment_id: usize, meta: Arc<Meta>, path: Option<PathBuf>, ext: Self::Extension)
    -> Self;

    fn segment_id(&self) -> usize;

    fn edges_counter(&self) -> &AtomicU32;

    fn num_edges(&self) -> u32 {
        self.edges_counter()
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// total number of addition and deletion events
    fn num_updates(&self) -> usize;

    fn head(&self) -> RwLockReadGuard<'_, MemEdgeSegment>;

    fn head_arc(&self) -> ArcRwLockReadGuard<MemEdgeSegment>;

    fn head_mut(&self) -> RwLockWriteGuard<'_, MemEdgeSegment>;

    fn head_mut_arc(&self) -> ArcRwLockWriteGuard<MemEdgeSegment>;

    fn try_head_mut_arc(&self) -> Option<ArcRwLockWriteGuard<MemEdgeSegment>>;

    fn set_dirty(&self, dirty: bool);

    fn is_dirty(&self) -> bool;

    /// notify that an edge was added (might need to write to disk)
    fn notify_write(
        &self,
        head: impl DerefMut<Target = MemEdgeSegment>,
    ) -> Result<(), StorageError>;

    fn increment_num_edges(&self) -> u32 {
        self.edges_counter()
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    fn has_edge(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        head: impl Deref<Target = MemEdgeSegment>,
    ) -> bool;

    fn immut_has_edge(&self, edge_pos: LocalPOS, layer_id: LayerId) -> bool;

    fn get_edge(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        head: impl Deref<Target = MemEdgeSegment>,
    ) -> Option<(VID, VID)>;

    fn entry<'a>(
        &'a self,
        edge_pos: LocalPOS,
        edge_ref: Option<EdgeRef>,
        dir: Dir,
    ) -> Self::Entry<'a>;

    fn layer_entry<'a>(
        &'a self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        dir: Dir,
    ) -> Option<Self::Entry<'a>>;

    fn locked(self: &Arc<Self>) -> Self::ArcLockedSegment;

    fn vacuum(&self, head: impl DerefMut<Target = MemEdgeSegment>) -> Result<(), StorageError>;

    /// Returns the latest lsn for the immutable part of this segment.
    fn immut_lsn(&self) -> LSN;

    fn flush(&self) -> Result<(), StorageError> {
        let mut head = self.head_mut();
        head.sort_deferred();
        self.flush_with_head(head)
    }

    fn flush_with_head(
        &self,
        head: impl DerefMut<Target = MemEdgeSegment>,
    ) -> Result<(), StorageError>;

    fn copy_to(&self, dst: &Path) -> Result<(), StorageError>;

    fn check_metadata_immut(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        prop_id: usize,
        prop: PropRef,
    ) -> Result<(), StorageError>;
}

pub trait LockedESegment: Send + Sync + std::fmt::Debug {
    type EntryRef<'a>: EdgeRefOps<'a>
    where
        Self: 'a;

    fn entry_ref<'a>(
        &'a self,
        edge_pos: impl Into<LocalPOS>,
        edge_ref: Option<EdgeRef>,
        dir: Dir,
    ) -> Self::EntryRef<'a>
    where
        Self: 'a;

    fn edge_iter<'a, 'b: 'a>(
        &'a self,
        layer_ids: &'b LayerIds,
    ) -> impl Iterator<Item = Self::EntryRef<'a>> + Send + Sync + 'a;

    fn edge_par_iter<'a, 'b: 'a>(
        &'a self,
        layer_ids: &'b LayerIds,
    ) -> impl ParallelIterator<Item = Self::EntryRef<'a>> + Sync + 'a;

    fn num_edges(&self) -> u32;

    /// Positions of this snapshot's edges in `window`.
    fn window_rows(&self, window: &TimeWindow, layers: impl Iterator<Item = LayerId>)
    -> WindowRows;
}

pub trait EdgeEntryOps<'a>: Send + Sync {
    type Ref<'b>: EdgeRefOps<'b>
    where
        'a: 'b,
        Self: 'b;

    fn as_ref<'b>(&'b self) -> Self::Ref<'b>
    where
        'a: 'b;
}

pub trait EdgeRefOps<'a>: Copy + Clone + Send + Sync {
    type Additions: TimeIndexOps<'a, IndexType = EventTime>;
    type Deletions: TimeIndexOps<'a, IndexType = EventTime>;
    type TProps: TPropOps<'a>;

    fn has_layer_inner(self, layer_id: LayerId) -> bool;

    fn internal_num_layers(self) -> usize;

    fn layer_additions(self, layer_id: LayerId) -> Self::Additions;
    fn layer_deletions(self, layer_id: LayerId) -> Self::Deletions;

    fn c_prop(self, layer_id: LayerId, prop_id: usize) -> Option<Prop>;

    fn layer_t_prop(self, layer_id: LayerId, prop_id: usize) -> Self::TProps;

    fn src(&self) -> Option<VID>;

    fn dst(&self) -> Option<VID>;

    fn dir(&self) -> Dir;

    fn nbr(&self) -> Option<VID> {
        match self.dir() {
            Dir::Into => self.src(),
            Dir::Out => self.dst(),
        }
    }

    fn edge_id(&self) -> EID;
    fn edge_ref(self) -> Option<EdgeRef>;
}
