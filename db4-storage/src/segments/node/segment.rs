use crate::{
    LocalPOS,
    api::{
        node_intervals::{self, Grain, NodeInterval, TimeOrder},
        nodes::{LockedNSSegment, NodeSegmentOps},
        time_index::{TimeWindow, WindowRows},
    },
    error::StorageError,
    loop_lock_write, loop_lock_write_arc,
    persist::{config::ConfigOps, strategy::PersistenceStrategy},
    properties::{PropEntry, WriteMode},
    segments::{
        HasRow, SegmentContainer,
        node::entry::{MemNodeEntry, MemNodeRef},
    },
    wal::LSN,
};
use either::Either;
use parking_lot::RwLock;
use raphtory_api::{
    ArcRwLockReadGuard, ArcRwLockWriteGuard,
    core::{
        Direction,
        entities::{
            EID, LayerId, VID,
            properties::{
                meta::Meta,
                prop::{AsPropRef, Prop, PropRef},
            },
        },
    },
};
use raphtory_core::{
    entities::{ELID, nodes::structure::adj::Adj},
    storage::timeindex::EventTime,
};
use std::ops::Range;
use std::{
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
};

#[derive(Debug)]
pub struct MemNodeSegment {
    segment_id: usize,
    max_page_len: u32,
    layers: Vec<SegmentContainer<AdjEntry>>,
    /// Counter that tracks the memory usage of the entire graph.
    global_memory_tracker: Arc<AtomicUsize>,
    est_size: usize,
    lsn: LSN,
}

impl Drop for MemNodeSegment {
    fn drop(&mut self) {
        self.global_memory_tracker
            .fetch_sub(self.est_size, Ordering::Relaxed);
    }
}

#[derive(Debug, Default, serde::Serialize)]
pub struct AdjEntry {
    row: usize,
    adj: Adj,
}

impl AdjEntry {
    pub fn degree(&self, d: Direction) -> usize {
        self.adj.degree(d)
    }

    pub fn edges(&self, d: Direction) -> impl Iterator<Item = (VID, EID)> + '_ {
        match d {
            Direction::IN => Either::Left(self.adj.inb_iter()),
            Direction::OUT => Either::Right(self.adj.out_iter()),
            Direction::BOTH => panic!("AdjEntry::edges: BOTH direction is not supported"),
        }
    }
}

impl HasRow for AdjEntry {
    fn row(&self) -> usize {
        self.row
    }

    fn row_mut(&mut self) -> &mut usize {
        &mut self.row
    }
}

impl AsRef<[SegmentContainer<AdjEntry>]> for MemNodeSegment {
    fn as_ref(&self) -> &[SegmentContainer<AdjEntry>] {
        &self.layers
    }
}

impl AsMut<[SegmentContainer<AdjEntry>]> for MemNodeSegment {
    fn as_mut(&mut self) -> &mut [SegmentContainer<AdjEntry>] {
        &mut self.layers
    }
}

impl MemNodeSegment {
    pub fn segment_id(&self) -> usize {
        self.segment_id
    }

    pub fn est_size(&self) -> usize {
        self.est_size
    }

    pub fn global_memory_tracker(&self) -> &Arc<AtomicUsize> {
        &self.global_memory_tracker
    }

    pub(crate) fn increment_global_memory_tracker(&self, increment: usize) {
        self.global_memory_tracker
            .fetch_add(increment, Ordering::Relaxed);
    }

    pub(crate) fn increment_est_size(&mut self, increment: usize) {
        self.est_size += increment;
    }

    pub fn get_or_create_layer(&mut self, layer_id: LayerId) -> &mut SegmentContainer<AdjEntry> {
        let layer_id = layer_id.0;
        if layer_id >= self.layers.len() {
            let max_page_len = self.layers[0].max_page_len();
            let segment_id = self.layers[0].segment_id();
            let meta = self.layers[0].meta().clone();

            self.layers.resize_with(layer_id + 1, || {
                SegmentContainer::new(segment_id, max_page_len, meta.clone())
            });
        }

        &mut self.layers[layer_id]
    }

    pub fn node_meta(&self) -> &Arc<Meta> {
        self.layers[0].meta()
    }

    pub fn num_layers(&self) -> usize {
        self.layers.len()
    }

    pub fn get_layer(&self, layer_id: LayerId) -> Option<&SegmentContainer<AdjEntry>> {
        self.layers.get(layer_id.0)
    }

    pub fn degree(&self, n: LocalPOS, layer_id: LayerId, dir: Direction) -> usize {
        self.get_adj(n, layer_id).map_or(0, |adj| adj.degree(dir))
    }

    pub fn lsn(&self) -> LSN {
        self.lsn
    }

    pub fn set_lsn(&mut self, lsn: LSN) {
        if lsn > self.lsn {
            self.lsn = lsn;
        }
    }

    /// Replaces this segment with an empty instance, returning the old segment
    /// with its data.
    ///
    /// The new segment will have the same number of layers as the original. The old one is
    /// ordered first ([`Self::sort_deferred`]): a bulk load may hand its head over mid-load, and
    /// outside a bulk load nothing is unordered.
    pub fn take(&mut self) -> Self {
        self.sort_deferred();
        let layers = self.layers.iter_mut().map(|layer| layer.take()).collect();
        let est_size = std::mem::take(&mut self.est_size);

        Self {
            segment_id: self.segment_id,
            max_page_len: self.max_page_len,
            global_memory_tracker: self.global_memory_tracker.clone(),
            layers,
            est_size,
            lsn: self.lsn,
        }
    }

    /// Orders what a bulk load left unordered (addition cells and inbound adjacency sets);
    /// cheap when nothing is.
    pub fn sort_deferred(&mut self) {
        for layer in &mut self.layers {
            layer.properties_mut().sort_deferred();
            layer.sort_unsorted_rows(|entry| entry.adj.sort_dedup_into());
        }
    }

    pub fn to_vid(&self, pos: LocalPOS) -> VID {
        pos.as_vid(self.segment_id, self.max_page_len)
    }

    #[inline(always)]
    fn get_adj(&self, n: LocalPOS, layer_id: LayerId) -> Option<&Adj> {
        let layer_id = layer_id.0;
        self.layers
            .get(layer_id)?
            .get(n)
            .map(|AdjEntry { adj, .. }| adj)
    }

    pub fn has_node(&self, n: LocalPOS, layer_id: LayerId) -> bool {
        let layer_id = layer_id.0;
        self.layers
            .get(layer_id)
            .is_some_and(|layer| layer.has_item(n))
    }

    pub fn get_out_edge(&self, n: LocalPOS, dst: VID, layer_id: LayerId) -> Option<EID> {
        self.get_adj(n, layer_id)
            .and_then(|adj| adj.get_edge(dst, Direction::OUT))
    }

    pub fn get_inb_edge(&self, n: LocalPOS, src: VID, layer_id: LayerId) -> Option<EID> {
        self.get_adj(n, layer_id)
            .and_then(|adj| adj.get_edge(src, Direction::IN))
    }

    pub fn out_edges(
        &self,
        n: LocalPOS,
        layer_id: LayerId,
    ) -> impl Iterator<Item = (VID, EID)> + '_ {
        self.get_adj(n, layer_id)
            .into_iter()
            .flat_map(|adj| adj.out_iter())
    }

    pub fn inb_edges(
        &self,
        n: LocalPOS,
        layer_id: LayerId,
    ) -> impl Iterator<Item = (VID, EID)> + '_ {
        self.get_adj(n, layer_id)
            .into_iter()
            .flat_map(|adj| adj.inb_iter())
    }

    pub fn new(
        segment_id: usize,
        max_page_len: u32,
        meta: Arc<Meta>,
        global_memory_tracker: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            segment_id,
            max_page_len,
            layers: vec![SegmentContainer::new(segment_id, max_page_len, meta)],
            global_memory_tracker,
            est_size: 0,
            lsn: 0,
        }
    }

    pub fn add_outbound_edge(
        &mut self,
        t: Option<EventTime>,
        src_pos: LocalPOS,
        dst: VID,
        e_id: ELID,
        mode: WriteMode,
    ) -> (bool, usize) {
        let dst = dst.into();
        let layer_id = e_id.layer();
        let layer = self.get_or_create_layer(layer_id);
        let est_size = layer.est_size();

        let (is_new_edge, row, new_entry) = {
            let add_out = layer.reserve_local_row(src_pos);
            let new_entry = add_out.is_new();
            let add_out = add_out.inner();
            let is_new_edge = add_out.adj.add_edge_out(dst, e_id.eid());
            let row = add_out.row;
            (is_new_edge, row, new_entry)
        };
        layer.inc_out_count(is_new_edge as usize);
        if let Some(t) = t {
            self.update_timestamp_inner(t, row, src_pos, e_id.into_outbound(), mode);
        }
        let layer_est_size = self.layers[layer_id.0].est_size();
        let added_size =
            (layer_est_size - est_size) + (is_new_edge as usize * size_of::<(VID, VID)>());
        (new_entry, added_size)
    }

    pub fn add_inbound_edge(
        &mut self,
        t: Option<EventTime>,
        dst_pos: LocalPOS,
        src: VID,
        e_id: ELID,
        mode: WriteMode,
    ) -> (bool, usize) {
        let layer_id = e_id.layer();
        let dst_pos = dst_pos.into();

        let layer = self.get_or_create_layer(layer_id);
        debug_assert!(
            mode == WriteMode::Bulk || !layer.has_unsorted_rows(),
            "online write during a bulk load"
        );
        let est_size = layer.est_size();

        let (is_new_edge, row, new_entry) = {
            let add_in = layer.reserve_local_row(dst_pos);
            let new_entry = add_in.is_new();
            let add_in = add_in.inner();
            let row = add_in.row;
            let is_new_edge = match mode {
                WriteMode::Online => add_in.adj.add_edge_into(src, e_id.eid()),
                // a bulk load adds each inbound edge once; duplicates are removed (and
                // uncounted) by `sort_deferred`
                WriteMode::Bulk => {
                    if add_in.adj.add_edge_into_unsorted(src, e_id.eid()) {
                        layer.mark_unsorted_row(row);
                    }
                    true
                }
            };
            (is_new_edge, row, new_entry)
        };

        layer.inc_inb_count(is_new_edge as usize);

        if let Some(t) = t {
            self.update_timestamp_inner(t, row, dst_pos, e_id.into_inbound(), mode);
        }
        let layer_est_size = self.layers[layer_id.0].est_size();
        let added_size =
            (layer_est_size - est_size) + (is_new_edge as usize * size_of::<(VID, VID)>());
        (new_entry, added_size)
    }

    fn update_timestamp_inner(
        &mut self,
        ts: EventTime,
        row: usize,
        pos: LocalPOS,
        e_id: ELID,
        mode: WriteMode,
    ) {
        let mut prop_mut_entry = self.layers[e_id.layer().0]
            .properties_mut()
            .get_mut_entry(row, pos);

        prop_mut_entry.addition_timestamp(ts, e_id, mode);
    }

    pub fn update_timestamp(
        &mut self,
        t: EventTime,
        node_pos: LocalPOS,
        e_id: ELID,
        mode: WriteMode,
    ) -> usize {
        let layer_id = e_id.layer();
        let (est_size, row) = {
            let segment_container = self.get_or_create_layer(layer_id); //&mut self.layers[e_id.layer()];
            let est_size = segment_container.est_size();
            let row = segment_container.reserve_local_row(node_pos).inner().row();
            (est_size, row)
        };
        self.update_timestamp_inner(t, row, node_pos, e_id, mode);
        let layer_est_size = self.layers[layer_id.0].est_size();
        layer_est_size - est_size
    }

    pub fn add_props<P: AsPropRef>(
        &mut self,
        t: EventTime,
        node_pos: LocalPOS,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) -> (bool, usize) {
        let layer = self.get_or_create_layer(layer_id);
        let est_size = layer.est_size();
        let row = layer.reserve_local_row(node_pos);
        let is_new = row.is_new();
        let row = row.inner().row;
        let mut prop_mut_entry = layer.properties_mut().get_mut_entry(row, node_pos);
        prop_mut_entry.append_t_props(t, props, WriteMode::Online);
        let layer_est_size = layer.est_size();
        (is_new, layer_est_size - est_size)
    }

    pub fn check_metadata(
        &self,
        node_pos: LocalPOS,
        layer_id: LayerId,
        prop_id: usize,
        prop: PropRef,
    ) -> Result<(), StorageError> {
        if let Some(layer) = self.layers.get(layer_id.0) {
            layer.check_metadata(node_pos, prop_id, prop)?;
        }
        Ok(())
    }

    pub fn update_metadata<P: AsPropRef>(
        &mut self,
        node_pos: LocalPOS,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) -> (bool, usize) {
        let segment_container = self.get_or_create_layer(layer_id);
        let est_size = segment_container.est_size();

        let row = segment_container.reserve_local_row(node_pos).map(|a| a.row);
        let is_new = row.is_new();
        let row = row.inner();
        let mut prop_mut_entry = segment_container
            .properties_mut()
            .get_mut_entry(row, node_pos);
        prop_mut_entry.append_const_props(props);

        let layer_est_size = segment_container.est_size();
        let added_size = (layer_est_size - est_size) + 8; // random estimate for constant properties
        (is_new, added_size)
    }

    pub fn get_metadata(
        &self,
        node_pos: LocalPOS,
        layer_id: LayerId,
        prop_id: usize,
    ) -> Option<Prop> {
        let segment_container = &self.layers[layer_id.0];
        segment_container.c_prop(node_pos, prop_id)
    }

    pub fn prop_entry(&self, node_pos: LocalPOS, layer_id: LayerId) -> Option<PropEntry<'_>> {
        let layer = self.get_layer(layer_id)?;
        layer.prop_entry(node_pos)
    }

    pub fn latest(&self) -> Option<EventTime> {
        Iterator::max(self.layers.iter().filter_map(|seg| seg.latest()))
    }

    pub fn earliest(&self) -> Option<EventTime> {
        Iterator::min(self.layers.iter().filter_map(|seg| seg.earliest()))
    }

    pub fn t_len(&self) -> usize {
        self.layers.iter().map(|seg| seg.t_len()).sum()
    }

    pub fn node_ref(&self, pos: LocalPOS) -> MemNodeRef<'_> {
        MemNodeRef::new(pos, self)
    }

    pub fn max_page_len(&self) -> u32 {
        self.max_page_len
    }
}

#[derive(Debug)]
pub struct NodeSegmentView<EXT> {
    inner: Arc<RwLock<MemNodeSegment>>,
    segment_id: usize,
    max_num_node: AtomicU32,
    ext: EXT,
}

/// A memory segment's head as its intervals read it.
#[derive(Debug, Clone)]
pub enum MemHead {
    /// A locked snapshot: the head as it was locked.
    Locked(Arc<ArcLockedSegmentView>),
    /// The segment's head, read under its lock for each interval. A memory segment is never
    /// frozen, so every row stays in it.
    Live(Arc<RwLock<MemNodeSegment>>),
}

impl MemHead {
    fn read<R>(&self, f: impl FnOnce(&MemNodeSegment) -> R) -> R {
        match self {
            MemHead::Locked(segment) => f(&segment.inner),
            MemHead::Live(head) => f(&head.read()),
        }
    }
}

/// A run of a memory segment's head ([`node_intervals::head_runs`]) for one layer family in
/// one event window: the head holds every update's time, so its rows are all `sure`.
#[derive(Debug, Clone)]
pub struct HeadInterval {
    head: MemHead,
    window: Range<EventTime>,
    lower: i64,
    upper: i64,
    layer: LayerId,
    events: bool,
    props: bool,
}

impl NodeInterval for HeadInterval {
    fn lower(&self) -> i64 {
        self.lower
    }

    fn upper(&self) -> i64 {
        self.upper
    }

    fn rows(&self) -> WindowRows {
        let window = node_intervals::clip(&self.window, self.lower, self.upper);
        let (layer, events, props) = (self.layer, self.events, self.props);
        self.head
            .read(|head| node_intervals::head_rows(head, layer, events, props, window))
    }
}

/// `head`'s runs of `families` in `window` at `grain`, as intervals in `order`; `now` is the
/// head as `head` reads it.
fn head_intervals<MNS: Deref<Target = MemNodeSegment> + Clone>(
    head: MemHead,
    window: Range<EventTime>,
    families: impl IntoIterator<Item = (LayerId, bool, bool)>,
    order: TimeOrder,
    grain: Grain,
) -> impl Iterator<Item = HeadInterval> + Send {
    // the runs are listed now, while `now` is held
    let families = families.into_iter().map(move |(layer, events, props)| {
        let head = head.clone();
        let runs = node_intervals::head_runs(head.deref(), layer, events, props, window.clone(), grain);
        let (head, window) = (head.clone(), window.clone());
        let runs = node_intervals::in_order(runs.into_iter(), order);
        runs.map(move |(lower, upper)| HeadInterval {
            head: head.clone(),
            window: window.clone(),
            lower,
            upper,
            layer,
            events,
            props,
        })
    });
    node_intervals::merge_in_order(families, order)
}

#[derive(Debug)]
pub struct ArcLockedSegmentView {
    inner: ArcRwLockReadGuard<MemNodeSegment>,
    num_nodes: u32,
}

impl ArcLockedSegmentView {
    pub fn new(inner: ArcRwLockReadGuard<MemNodeSegment>, num_nodes: u32) -> Self {
        Self { inner, num_nodes }
    }
}

impl LockedNSSegment for ArcLockedSegmentView {
    type EntryRef<'a> = MemNodeRef<'a>;

    fn num_nodes(&self) -> u32 {
        self.num_nodes
    }

    fn window_rows(&self, window: &TimeWindow, layers: &[LayerId]) -> WindowRows {
        window.segment_rows(true, layers, |layer, act, prop| {
            let head = self.inner.get_layer(layer);
            window.layer_rows(std::iter::empty(), head, prop, act)
        })
    }

    type Interval = HeadInterval;

    fn node_intervals(
        self: &Arc<Self>,
        window: Range<EventTime>,
        layers: &[LayerId],
        order: TimeOrder,
        grain: Grain,
    ) -> Option<impl Iterator<Item = HeadInterval> + Send> {
        let head = MemHead::Locked(self.clone());
        let families = node_intervals::families(layers);
        Some(head_intervals(
            head,
            &self.inner,
            window,
            families,
            order,
            grain,
        ))
    }

    fn entry_ref<'a>(&'a self, pos: impl Into<LocalPOS>) -> Self::EntryRef<'a> {
        let pos = pos.into();
        MemNodeRef::new(pos, &self.inner)
    }
}

impl<P: PersistenceStrategy<NS = NodeSegmentView<P>>> NodeSegmentOps for NodeSegmentView<P> {
    type Extension = P;

    type Entry<'a> = MemNodeEntry<'a, parking_lot::RwLockReadGuard<'a, MemNodeSegment>>;

    type ArcLockedSegment = ArcLockedSegmentView;

    fn latest(&self) -> Option<EventTime> {
        self.head().latest()
    }

    fn earliest(&self) -> Option<EventTime> {
        self.head().latest()
    }

    fn t_len(&self) -> usize {
        self.head().t_len()
    }

    fn load(
        _segment_id: usize,
        _node_meta: Arc<Meta>,
        _edge_meta: Arc<Meta>,
        _path: impl AsRef<std::path::Path>,
        _ext: Self::Extension,
    ) -> Result<Self, StorageError>
    where
        Self: Sized,
    {
        Err(StorageError::GenericFailure(
            "load not supported".to_string(),
        ))
    }

    fn new(
        segment_id: usize,
        meta: Arc<Meta>,
        _edge_meta: Arc<Meta>,
        _path: Option<PathBuf>,
        ext: Self::Extension,
    ) -> Self {
        let max_page_len = ext.config().max_node_page_len();
        let inner = RwLock::new(MemNodeSegment::new(
            segment_id,
            max_page_len,
            meta,
            ext.memory_tracker().clone(),
        ));
        let inner = Arc::new(inner);

        Self {
            inner,
            segment_id,
            ext: ext,
            max_num_node: AtomicU32::new(0),
        }
    }

    fn segment_id(&self) -> usize {
        self.segment_id
    }

    fn max_segment_len(&self) -> u32 {
        self.ext.config().max_node_page_len()
    }

    fn is_dirty(&self) -> bool {
        true
    }

    #[inline(always)]
    fn head_arc(&self) -> ArcRwLockReadGuard<MemNodeSegment> {
        self.inner.read_arc_recursive()
    }

    #[inline(always)]
    fn head_mut_arc(&self) -> ArcRwLockWriteGuard<MemNodeSegment> {
        loop_lock_write_arc(&self.inner)
    }

    fn try_head_mut_arc(&self) -> Option<ArcRwLockWriteGuard<MemNodeSegment>> {
        self.inner.try_write_arc()
    }

    #[inline(always)]
    fn head(&self) -> parking_lot::RwLockReadGuard<'_, MemNodeSegment> {
        self.inner.read_recursive()
    }

    #[inline(always)]
    fn head_mut(&self) -> parking_lot::RwLockWriteGuard<'_, MemNodeSegment> {
        loop_lock_write(&self.inner)
    }

    fn try_head_mut_for(
        &self,
        timeout: std::time::Duration,
    ) -> Option<parking_lot::RwLockWriteGuard<'_, MemNodeSegment>> {
        self.inner.try_write_for(timeout)
    }

    fn notify_write(
        &self,
        _head: impl DerefMut<Target = MemNodeSegment>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn set_dirty(&self, _dirty: bool) {}

    fn has_node(&self, _pos: LocalPOS, _layer_id: LayerId) -> bool {
        false
    }

    fn get_out_edge(
        &self,
        pos: LocalPOS,
        dst: impl Into<VID>,
        layer_id: LayerId,
        head: impl Deref<Target = MemNodeSegment>,
    ) -> Option<EID> {
        head.get_out_edge(pos, dst.into(), layer_id)
    }

    fn get_inb_edge(
        &self,
        pos: LocalPOS,
        src: impl Into<VID>,
        layer_id: LayerId,
        head: impl Deref<Target = MemNodeSegment>,
    ) -> Option<EID> {
        head.get_inb_edge(pos, src.into(), layer_id)
    }

    fn entry<'a>(&'a self, pos: impl Into<LocalPOS>) -> Self::Entry<'a> {
        let pos = pos.into();
        MemNodeEntry::new(pos, self.head())
    }

    fn locked(&self) -> Self::ArcLockedSegment {
        ArcLockedSegmentView::new(self.inner.read_arc(), self.num_nodes())
    }

    fn node_intervals(
        &self,
        window: Range<EventTime>,
        layers: &[LayerId],
        order: TimeOrder,
        grain: Grain,
    ) -> Option<impl Iterator<Item = HeadInterval> + Send> {
        // the runs are listed under the lock; each run's rows are read under it again
        let families = node_intervals::families(layers);
        Some(head_intervals(head, &now, window, families, order, grain))
    }

    fn flush_with_head(
        &self,
        _head: impl DerefMut<Target = MemNodeSegment>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn copy_to(&self, _dst: &Path) -> Result<(), StorageError> {
        Ok(())
    }

    fn vacuum(&self, _head: impl DerefMut<Target = MemNodeSegment>) -> Result<(), StorageError> {
        Ok(())
    }

    fn immut_lsn(&self) -> LSN {
        0
    }

    fn nodes_counter(&self) -> &AtomicU32 {
        &self.max_num_node
    }

    fn num_layers(&self) -> usize {
        self.head().layers.len()
    }

    fn layer_count(&self, layer_id: LayerId) -> u32 {
        self.head()
            .get_layer(layer_id)
            .map_or(0, |layer| layer.len())
    }

    fn get_metadata_immut(
        &self,
        _pos: LocalPOS,
        _layer_id: LayerId,
        _prop_id: usize,
    ) -> Option<Prop> {
        None
    }

    fn check_metadata_immut(
        &self,
        _pos: LocalPOS,
        _layer_id: LayerId,
        _prop_id: usize,
        _prop_ref: PropRef,
    ) -> Result<(), StorageError> {
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use crate::{
        LocalPOS, NodeSegmentView,
        api::nodes::NodeSegmentOps,
        pages::{layer_counter::GraphStats, node_page::writer::NodeWriter},
        persist::{
            config::BaseConfig,
            strategy::{NoOpStrategy, PersistenceStrategy},
        },
    };
    use raphtory_api::core::{
        entities::{
            edges::edge_ref::Dir,
            properties::{
                meta::{Meta, STATIC_GRAPH_LAYER_ID},
                prop::{Prop, PropType},
            },
        },
        storage::timeindex::EventTime,
    };
    use raphtory_core::entities::{EID, ELID, VID};
    use std::sync::Arc;
    use tempfile::tempdir;

    /// The reverse time indexes map times to positions, whatever order the positions were
    /// first written in: here position 5 is row 0 and position 2 is row 1, in each layer.
    #[test]
    fn reverse_time_indexes_hold_positions() {
        use super::MemNodeSegment;
        use crate::properties::WriteMode;
        use raphtory_api::core::{entities::LayerId, storage::timeindex::AsTime};

        let meta = Arc::new(Meta::default());
        let mut segment = MemNodeSegment::new(0, 10, meta, Default::default());
        let none = std::iter::empty::<(usize, Prop)>;
        segment.add_props(EventTime::start(1), LocalPOS(5), LayerId(0), none());
        segment.add_props(EventTime::start(2), LocalPOS(2), LayerId(0), none());
        let edge = |id, dir| ELID::new_addition(EID(id), LayerId(1), dir);
        segment.add_outbound_edge(
            Some(EventTime::start(3)),
            LocalPOS(7),
            VID(1),
            edge(0, Dir::Out),
            WriteMode::Online,
        );
        segment.add_inbound_edge(
            Some(EventTime::start(4)),
            LocalPOS(3),
            VID(1),
            edge(1, Dir::Into),
            WriteMode::Online,
        );
        let props: Vec<_> = segment
            .get_layer(LayerId(0))
            .unwrap()
            .properties()
            .reverse_tindex_props()
            .map(|(t, pos)| (t.t(), pos))
            .collect();
        let events: Vec<_> = segment
            .get_layer(LayerId(1))
            .unwrap()
            .properties()
            .reverse_tindex_events()
            .map(|(t, pos, _)| (t.t(), pos))
            .collect();
        assert_eq!(props, vec![(1, LocalPOS(5)), (2, LocalPOS(2))]);
        assert_eq!(events, vec![(3, LocalPOS(7)), (4, LocalPOS(3))]);
    }

    /// A memory segment answers a window from its reverse time indexes: positions updated
    /// inside are sure, at a bound time maybe, outside absent.
    #[test]
    fn memory_segment_answers_a_window() {
        use super::{ArcLockedSegmentView, MemNodeSegment};
        use crate::{
            api::{
                nodes::LockedNSSegment,
                time_index::{TimeWindow, WindowRows},
            },
            properties::WriteMode,
        };
        use raphtory_api::core::{entities::LayerId, storage::timeindex::EventTime};
        use roaring::RoaringBitmap;

        let meta = Arc::new(Meta::default());
        let mut segment = MemNodeSegment::new(0, 10, meta, Default::default());
        let none = std::iter::empty::<(usize, Prop)>;
        segment.add_props(EventTime::start(1), LocalPOS(5), LayerId(0), none());
        segment.add_props(EventTime::start(2), LocalPOS(4), LayerId(0), none());
        segment.add_props(EventTime::start(3), LocalPOS(2), LayerId(0), none());
        segment.add_props(EventTime::start(6), LocalPOS(6), LayerId(0), none());
        let edge = |id, dir| ELID::new_addition(EID(id), LayerId(1), dir);
        segment.add_outbound_edge(
            Some(EventTime::start(5)),
            LocalPOS(7),
            VID(1),
            edge(0, Dir::Out),
            WriteMode::Online,
        );
        segment.add_inbound_edge(
            Some(EventTime::start(7)),
            LocalPOS(3),
            VID(1),
            edge(1, Dir::Into),
            WriteMode::Online,
        );
        let locked =
            ArcLockedSegmentView::new(Arc::new(parking_lot::RwLock::new(segment)).read_arc(), 8);
        let rows = |persistent, layers: &[LayerId]| {
            let window = TimeWindow {
                persistent,
                start: EventTime::start(2),
                end: EventTime::start(6),
            };
            locked.window_rows(&window, layers)
        };
        let set = |positions: &[u32]| positions.iter().copied().collect::<RoaringBitmap>();
        let expected = |sure: &[u32], maybe: &[u32]| WindowRows {
            sure: set(sure),
            maybe: set(maybe),
        };
        assert_eq!(rows(false, &[LayerId(1)]), expected(&[2, 4, 7], &[]));
        // layer 1 holds the edge events; the static layer's properties are always read
        assert_eq!(rows(false, &[LayerId(0)]), expected(&[2, 4], &[]));
        assert_eq!(rows(true, &[LayerId(1)]), expected(&[], &[2, 4, 5, 7]));
        // no layer selected, as in a graph without edge layers: the static layer answers
        assert_eq!(rows(false, &[]), expected(&[2, 4], &[]));
    }

    /// A memory segment's intervals fold into its `window_rows` for event windows, in both
    /// orders, and span exactly the updates of their family in the window.
    #[test]
    fn memory_segment_intervals_answer_as_window_rows() {
        use super::{ArcLockedSegmentView, MemNodeSegment};
        use crate::{
            api::{
                node_intervals::{Grain, NodeInterval, TimeOrder},
                nodes::LockedNSSegment,
                time_index::{TimeWindow, WindowRows},
            },
            properties::WriteMode,
        };
        use proptest::prelude::*;
        use raphtory_api::core::{
            entities::LayerId,
            storage::timeindex::{AsTime, EventTime},
        };

        // (time, event id, position, layer 0 = node property, else an edge in that layer)
        let update = (-10i64..10, 0usize..3, 0usize..8, 0usize..3);
        proptest!(|(
            updates in prop::collection::vec(update, 0..40),
            a in -12i64..12,
            b in -12i64..12,
            ids in (0usize..3, 0usize..3),
        )| {
            let meta = Arc::new(Meta::default());
            let mut segment = MemNodeSegment::new(0, 10, meta, Default::default());
            for (i, &(t, id, pos, layer)) in updates.iter().enumerate() {
                let time = EventTime(t, id);
                match layer {
                    0 => {
                        segment.add_props(time, LocalPOS(pos as u32), LayerId(0),
                            std::iter::empty::<(usize, Prop)>());
                    }
                    _ => {
                        let edge = ELID::new_addition(EID(i), LayerId(layer), Dir::Out);
                        segment.add_outbound_edge(Some(time), LocalPOS(pos as u32), VID(1),
                            edge, WriteMode::Online);
                    }
                }
            }
            let locked = Arc::new(ArcLockedSegmentView::new(
                Arc::new(parking_lot::RwLock::new(segment)).read_arc(),
                8,
            ));
            let (start, end) = (EventTime(a.min(b), ids.0), EventTime(a.max(b) + 1, ids.1));
            let window = TimeWindow { persistent: false, start, end };
            for layers in [vec![], vec![LayerId(1)], vec![LayerId(2)], vec![LayerId(1), LayerId(2)], vec![LayerId(0), LayerId(1), LayerId(2)]] {
                let layers = &layers;
                let want = locked.window_rows(&window, layers);
                prop_assert_eq!(&locked.rows_in(&window, layers), &want);
                for order in [TimeOrder::NewestFirst, TimeOrder::OldestFirst] {
                    let mut got = WindowRows::default();
                    let mut last: Option<(i64, i64)> = None;
                    for interval in locked.node_intervals(start..end, layers, order, Grain::Bucket).unwrap() {
                        let (lower, upper) = (interval.lower(), interval.upper());
                        prop_assert!(lower <= upper);
                        prop_assert!(start.t() <= lower && upper <= end.t());
                        if let Some((l, u)) = last {
                            match order {
                                TimeOrder::NewestFirst => prop_assert!(u >= upper),
                                TimeOrder::OldestFirst => prop_assert!(l <= lower),
                            }
                        }
                        last = Some((lower, upper));
                        let rows = interval.rows();
                        prop_assert!(rows.maybe.is_empty() && !rows.sure.is_empty());
                        got.sure |= rows.sure;
                    }
                    prop_assert_eq!(&got, &want, "{:?}", order);
                }
            }
        });
    }

    #[test]
    fn est_size_changes() {
        let node_meta = Arc::new(Meta::default());
        let edge_meta = Arc::new(Meta::default());
        let path = tempdir().unwrap();
        let config = BaseConfig::default()
            .with_max_node_page_len(10)
            .with_max_edge_page_len(10);
        let ext = NoOpStrategy::new(None, config).unwrap();
        let segment_id = 0;
        let segment = NodeSegmentView::new(
            segment_id,
            node_meta.clone(),
            edge_meta,
            Some(path.path().to_path_buf()),
            ext.clone(),
        );

        let stats = GraphStats::default();
        let mut writer = NodeWriter::new(segment.head_mut(), &segment, &stats);

        let est_size1 = writer.head.est_size();
        assert_eq!(est_size1, 0);

        writer.add_outbound_edge(
            Some(EventTime::start(1)),
            LocalPOS(1),
            VID(3),
            EID(7).into_layer_addition(STATIC_GRAPH_LAYER_ID, Dir::Out),
        );

        let est_size2 = writer.head.est_size();
        assert!(
            est_size2 > est_size1,
            "Estimated size should be greater than 0 after adding an edge"
        );

        writer.add_inbound_edge(
            Some(EventTime::start(1)),
            LocalPOS(2),
            VID(4),
            EID(8).into_layer_addition(STATIC_GRAPH_LAYER_ID, Dir::Into),
        );

        let est_size3 = writer.head.est_size();
        assert!(
            est_size3 > est_size2,
            "Estimated size should increase after adding an inbound edge"
        );

        // no change when adding the same edge again

        writer.add_outbound_edge(
            None,
            LocalPOS(1),
            VID(3),
            EID(7).into_layer_addition(STATIC_GRAPH_LAYER_ID, Dir::Out),
        );

        let est_size4 = writer.head.est_size();
        assert_eq!(
            est_size4, est_size3,
            "Estimated size should not change when adding the same edge again"
        );

        // add constant properties

        let prop_id = node_meta
            .metadata_mapper()
            .get_or_create_and_validate("a", PropType::U64)
            .unwrap()
            .inner();

        writer.update_c_props(
            LocalPOS(1),
            STATIC_GRAPH_LAYER_ID,
            [(prop_id, Prop::U64(73))],
        );

        let est_size5 = writer.head.est_size();
        assert!(
            est_size5 > est_size4,
            "Estimated size should increase after adding constant properties"
        );

        writer.update_timestamp(
            EventTime::start(17),
            LocalPOS(1),
            ELID::new_addition(EID(0), STATIC_GRAPH_LAYER_ID, Dir::Out),
        );

        let est_size6 = writer.head.est_size();
        assert!(
            est_size6 > est_size5,
            "Estimated size should increase after updating timestamp"
        );

        // add temporal properties
        let prop_id = node_meta
            .temporal_prop_mapper()
            .get_or_create_and_validate("b", PropType::F64)
            .unwrap()
            .inner();

        writer.add_props(
            EventTime::start(42),
            LocalPOS(1),
            STATIC_GRAPH_LAYER_ID,
            [(prop_id, Prop::F64(4.13))],
        );

        let est_size7 = writer.head.est_size();
        assert!(
            est_size7 > est_size6,
            "Estimated size should increase after adding temporal properties"
        );

        writer.add_props(
            EventTime::start(72),
            LocalPOS(1),
            STATIC_GRAPH_LAYER_ID,
            [(prop_id, Prop::F64(5.41))],
        );

        let est_size8 = writer.head.est_size();
        assert!(
            est_size8 > est_size7,
            "Estimated size should increase after adding another temporal property"
        );

        drop(writer);

        // after drop the global estimated size should be the same as the last estimated size of the writer
        assert_eq!(ext.memory_usage(), est_size8);

        drop(segment);

        // after the segment is dropped, the global estimated size should be zero (no more usage)
        assert_eq!(ext.memory_usage(), 0);
    }
}
