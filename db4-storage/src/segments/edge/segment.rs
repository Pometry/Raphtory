use crate::{
    LocalPOS,
    api::{
        edges::{EdgeSegmentOps, LockedESegment},
        time_index::{
            EdgeIndexRows, EdgeUpdates, RowQuery, WindowRows, combine_live, head_edge_rows,
            head_live_source,
        },
    },
    error::StorageError,
    persist::{config::ConfigOps, strategy::PersistenceStrategy},
    properties::{PropMutEntry, WriteMode},
    segments::{
        HasRow, SegmentContainer,
        edge::entry::{MemEdgeEntry, MemEdgeRef},
    },
    utils::Iter4,
    wal::LSN,
};
use raphtory_api::{
    ArcRwLockReadGuard, ArcRwLockWriteGuard,
    core::{
        entities::{
            LayerId, VID,
            edges::edge_ref::Dir,
            properties::{
                meta::{Meta, STATIC_GRAPH_LAYER_ID},
                prop::{AsPropRef, PropRef},
            },
        },
        storage::dict_mapper::MaybeNew,
    },
};
use raphtory_api_macros::box_on_debug_lifetime;
use raphtory_core::{
    entities::{LayerIds, edges::edge_ref::EdgeRef},
    storage::timeindex::{AsTime, EventTime},
};
use rayon::prelude::*;
use std::{
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
};

#[derive(Debug, Default)]
pub struct EdgeEntry {
    pub src: VID,
    pub dst: VID,
    pub row: usize,
}

impl HasRow for EdgeEntry {
    fn row(&self) -> usize {
        self.row
    }

    fn row_mut(&mut self) -> &mut usize {
        &mut self.row
    }
}

#[derive(Debug)]
pub struct MemEdgeSegment {
    layers: Vec<SegmentContainer<EdgeEntry>>,
    est_size: usize,
    global_memory_tracker: Arc<AtomicUsize>,
    lsn: LSN,
}

impl AsRef<[SegmentContainer<EdgeEntry>]> for MemEdgeSegment {
    fn as_ref(&self) -> &[SegmentContainer<EdgeEntry>] {
        &self.layers
    }
}

impl AsMut<[SegmentContainer<EdgeEntry>]> for MemEdgeSegment {
    fn as_mut(&mut self) -> &mut [SegmentContainer<EdgeEntry>] {
        &mut self.layers
    }
}

impl MemEdgeSegment {
    pub fn new(
        segment_id: usize,
        max_page_len: u32,
        meta: Arc<Meta>,
        global_memory_tracker: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            layers: vec![SegmentContainer::new(segment_id, max_page_len, meta)],
            est_size: 0,
            global_memory_tracker,
            lsn: 0,
        }
    }

    pub fn segment_id(&self) -> usize {
        self.layers[0].segment_id()
    }

    pub(crate) fn increment_global_memory_tracker(&self, increment: usize) {
        self.global_memory_tracker
            .fetch_add(increment, Ordering::Relaxed);
    }

    pub fn global_memory_tracker(&self) -> &Arc<AtomicUsize> {
        &self.global_memory_tracker
    }

    pub fn edge_meta(&self) -> &Arc<Meta> {
        self.layers[0].meta()
    }

    pub fn get_or_create_layer(&mut self, layer_id: LayerId) -> &mut SegmentContainer<EdgeEntry> {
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

    pub fn num_layers(&self) -> usize {
        self.layers.len()
    }

    pub fn get_layer(&self, layer_id: LayerId) -> Option<&SegmentContainer<EdgeEntry>> {
        self.layers.get(layer_id.0)
    }

    pub fn est_size(&self) -> usize {
        self.est_size
    }

    pub fn lsn(&self) -> u64 {
        self.lsn
    }

    pub fn set_lsn(&mut self, lsn: u64) {
        self.lsn = lsn;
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
        let est_size = self.est_size();
        self.est_size = 0;

        Self {
            layers,
            est_size,
            global_memory_tracker: self.global_memory_tracker.clone(),
            lsn: self.lsn,
        }
    }

    pub fn max_page_len(&self) -> u32 {
        self.layers[0].max_page_len()
    }

    /// Orders what a bulk load left unordered; cheap when nothing is.
    pub fn sort_deferred(&mut self) {
        for layer in &mut self.layers {
            layer.properties_mut().sort_deferred();
        }
    }

    pub fn get_edge(&self, edge_pos: LocalPOS, layer_id: LayerId) -> Option<(VID, VID)> {
        self.layers
            .get(layer_id.0)?
            .get(edge_pos)
            .map(|entry| (entry.src, entry.dst))
    }

    /// insert an edge
    ///
    /// returns a boolean flag indicating if the edge is new
    pub fn insert_edge_internal<T: AsTime, P: AsPropRef>(
        &mut self,
        t: T,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) -> bool {
        self.insert_edge_with(t, edge_pos, src, dst, layer_id, props, WriteMode::Online)
    }

    /// As [`Self::insert_edge_internal`], ordering the property times as `mode` says.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_edge_with<T: AsTime, P: AsPropRef>(
        &mut self,
        t: T,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
        mode: WriteMode,
    ) -> bool {
        // Ensure we have enough layers
        self.ensure_layer(layer_id);
        let est_size = self.layers[layer_id.0].est_size();

        let (local_row, is_new) = self
            .reserve_local_row(edge_pos, src, dst, layer_id)
            .into_inner_with_status();

        let mut prop_entry: PropMutEntry<'_> = self.layers[layer_id.0]
            .properties_mut()
            .get_mut_entry(local_row, edge_pos);

        let ts = EventTime::new(t.t(), t.i());
        prop_entry.append_t_props(ts, props, mode);

        let layer_est_size = self.layers[layer_id.0].est_size();
        self.est_size += layer_est_size.saturating_sub(est_size);
        is_new
    }

    /// delete an edge
    ///
    /// returns a boolean flag indicating if the edge is new
    pub fn delete_edge_internal<T: AsTime>(
        &mut self,
        t: T,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        layer_id: LayerId,
    ) -> bool {
        self.delete_edge_with(t, edge_pos, src, dst, layer_id, WriteMode::Online)
    }

    /// As [`Self::delete_edge_internal`], ordering the edge event times as `mode` says.
    pub(crate) fn delete_edge_with<T: AsTime>(
        &mut self,
        t: T,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        layer_id: LayerId,
        mode: WriteMode,
    ) -> bool {
        let t = EventTime::new(t.t(), t.i());

        // Ensure we have enough layers
        self.ensure_layer(layer_id);
        let est_size = self.layers[layer_id.0].est_size();

        let (local_row, is_new) = self
            .reserve_local_row(edge_pos, src, dst, layer_id)
            .into_inner_with_status();
        let props = self.layers[layer_id.0].properties_mut();
        props
            .get_mut_entry(local_row, edge_pos)
            .deletion_timestamp(t, mode);
        let layer_est_size = self.layers[layer_id.0].est_size();
        self.est_size += layer_est_size.saturating_sub(est_size);
        is_new
    }

    /// add static edge
    ///
    /// returns flag indicating if edge is new
    pub fn insert_static_edge_internal(
        &mut self,
        edge_pos: LocalPOS,
        src: impl Into<VID>,
        dst: impl Into<VID>,
        layer_id: LayerId,
    ) -> bool {
        let src = src.into();
        let dst = dst.into();

        // Ensure we have enough layers
        self.ensure_layer(layer_id);
        let est_size = self.layers[layer_id.0].est_size();

        let is_new = self
            .reserve_local_row(edge_pos, src, dst, layer_id)
            .is_new();
        let layer_est_size = self.layers[layer_id.0].est_size();
        self.est_size += layer_est_size.saturating_sub(est_size);
        is_new
    }

    fn ensure_layer(&mut self, layer_id: LayerId) {
        let layer_id = layer_id.0;
        if layer_id >= self.layers.len() {
            // Get details from first layer to create consistent new layers.
            if let Some(first_layer) = self.layers.first() {
                let segment_id = first_layer.segment_id();
                let max_page_len = first_layer.max_page_len();
                let meta = first_layer.meta().clone();

                // Extend with new layers
                while self.layers.len() <= layer_id {
                    self.layers.push(SegmentContainer::new(
                        segment_id,
                        max_page_len,
                        meta.clone(),
                    ));
                }
            }
        }
    }

    fn reserve_local_row(
        &mut self,
        edge_pos: LocalPOS,
        src: impl Into<VID>,
        dst: impl Into<VID>,
        layer_id: LayerId,
    ) -> MaybeNew<usize> {
        let src = src.into();
        let dst = dst.into();

        let mut row = self.layers[layer_id.0].reserve_local_row(edge_pos);
        let inner = row.as_mut().inner();
        inner.src = src;
        inner.dst = dst;
        row.map(|row| row.row)
    }

    pub fn check_metadata(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        prop_id: usize,
        prop: PropRef,
    ) -> Result<(), StorageError> {
        if let Some(layer) = self.layers.get(layer_id.0) {
            layer.check_metadata(edge_pos, prop_id, prop)?;
        }

        Ok(())
    }

    pub fn update_const_properties<P: AsPropRef>(
        &mut self,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) {
        // Ensure we have enough layers
        self.ensure_layer(layer_id);
        let est_size = self.layers[layer_id.0].est_size();
        let local_row = self.reserve_local_row(edge_pos, src, dst, layer_id).inner();
        let mut prop_entry: PropMutEntry<'_> = self.layers[layer_id.0]
            .properties_mut()
            .get_mut_entry(local_row, edge_pos);
        prop_entry.append_const_props(props);

        let layer_est_size = self.layers[layer_id.0].est_size() + 8;
        self.est_size += layer_est_size.saturating_sub(est_size);
    }

    pub fn has_edge(&self, pos: LocalPOS, layer_id: LayerId) -> bool {
        self.layers
            .get(layer_id.0)
            .is_some_and(|layer| layer.has_item(pos))
    }

    pub fn latest(&self) -> Option<EventTime> {
        Iterator::max(self.layers.iter().filter_map(|seg| seg.latest()))
    }

    pub fn earliest(&self) -> Option<EventTime> {
        Iterator::min(self.layers.iter().filter_map(|seg| seg.earliest()))
    }

    #[inline]
    pub fn t_len(&self, layer_id: usize) -> usize {
        self.layers.get(layer_id).map_or(0, |layer| layer.t_len())
    }

    pub fn num_updates(&self) -> usize {
        self.layers
            .iter()
            .map(|layer| layer.properties.num_updates())
            .sum()
    }
}

impl Drop for MemEdgeSegment {
    fn drop(&mut self) {
        self.global_memory_tracker
            .fetch_sub(self.est_size, Ordering::Relaxed);
    }
}

// Update EdgeSegmentView implementation to use multiple layers
#[derive(Debug)]
pub struct EdgeSegmentView<EXT> {
    segment: Arc<parking_lot::RwLock<MemEdgeSegment>>,
    segment_id: usize,
    num_edges: AtomicU32,
    _ext: EXT,
}

#[derive(Debug)]
pub struct ArcLockedSegmentView {
    inner: ArcRwLockReadGuard<MemEdgeSegment>,
    num_edges: u32,
}

impl ArcLockedSegmentView {
    fn edge_iter_layer<'a>(
        &'a self,
        layer_id: LayerId,
    ) -> impl Iterator<Item = MemEdgeRef<'a>> + Send + Sync + 'a {
        self.inner
            .layers
            .get(layer_id.0)
            .into_iter()
            .flat_map(|layer| layer.filled_positions())
            .map(move |pos| MemEdgeRef::new(pos, &self.inner, Dir::Out))
    }
}

impl LockedESegment for ArcLockedSegmentView {
    type EntryRef<'a> = MemEdgeRef<'a>;

    fn entry_ref<'a>(
        &'a self,
        edge_pos: impl Into<LocalPOS>,
        _edge_ref: Option<EdgeRef>,
        dir: Dir,
    ) -> Self::EntryRef<'a>
    where
        Self: 'a,
    {
        let edge_pos = edge_pos.into();
        MemEdgeRef::new(edge_pos, &self.inner, dir)
    }

    #[box_on_debug_lifetime]
    fn edge_iter<'a, 'b: 'a>(
        &'a self,
        layer_ids: &'b LayerIds,
    ) -> impl Iterator<Item = Self::EntryRef<'a>> + Send + Sync + 'a {
        match layer_ids {
            LayerIds::None => Iter4::I(std::iter::empty()),
            LayerIds::All => Iter4::J(self.edge_iter_layer(STATIC_GRAPH_LAYER_ID)),
            LayerIds::One(layer_id) => Iter4::K(self.edge_iter_layer(*layer_id)),
            LayerIds::Multiple(multiple) => Iter4::L(
                self.edge_iter_layer(STATIC_GRAPH_LAYER_ID)
                    .filter(|pos| pos.has_layers(multiple)),
            ),
        }
    }

    fn edge_par_iter<'a, 'b: 'a>(
        &'a self,
        layer_ids: &'b LayerIds,
    ) -> impl ParallelIterator<Item = Self::EntryRef<'a>> + 'a {
        // One concrete pipeline for every `LayerIds` variant (rather than an `Iter4` of
        // per-variant pipelines) so downstream rayon consumers are only compiled once.
        let (layer_id, multiple) = match layer_ids {
            LayerIds::None => (None, None),
            LayerIds::All => (Some(STATIC_GRAPH_LAYER_ID), None),
            LayerIds::One(layer_id) => (Some(*layer_id), None),
            LayerIds::Multiple(multiple) => (Some(STATIC_GRAPH_LAYER_ID), Some(multiple)),
        };
        layer_id
            .and_then(|layer_id| self.inner.layers.get(layer_id.0))
            .into_par_iter()
            .flat_map(|layer| layer.filled_positions_par())
            .map(move |pos| MemEdgeRef::new(pos, &self.inner, Dir::Out))
            .filter(move |pos| multiple.is_none_or(|multiple| pos.has_layers(multiple)))
    }

    fn num_edges(&self) -> u32 {
        self.num_edges
    }
}

impl EdgeIndexRows for ArcLockedSegmentView {
    fn num_layers(&self) -> usize {
        self.inner.num_layers()
    }

    fn edge_rows(&self, updates: EdgeUpdates, layer: LayerId, query: &RowQuery) -> WindowRows {
        let head = self.inner.get_layer(layer);
        head.map(|head| head_edge_rows(head, updates, query))
            .unwrap_or_default()
    }

    fn edges_live(&self, layer: LayerId, t: EventTime) -> WindowRows {
        let head = self.inner.get_layer(layer);
        combine_live(head.map(|head| head_live_source(head, t)))
    }
}

impl<P: PersistenceStrategy<ES = EdgeSegmentView<P>>> EdgeSegmentOps for EdgeSegmentView<P> {
    type Extension = P;

    type Entry<'a> = MemEdgeEntry<'a, parking_lot::RwLockReadGuard<'a, MemEdgeSegment>>;

    type ArcLockedSegment = ArcLockedSegmentView;

    fn latest(&self) -> Option<EventTime> {
        self.head().latest()
    }

    fn earliest(&self) -> Option<EventTime> {
        self.head().earliest()
    }

    fn t_len(&self, layer_id: usize) -> usize {
        self.head().t_len(layer_id)
    }

    fn num_layers(&self) -> usize {
        self.head().layers.len()
    }

    fn layer_count(&self, layer_id: LayerId) -> u32 {
        self.head()
            .get_layer(layer_id)
            .map_or(0, |layer| layer.len())
    }

    fn load(
        _segment_id: usize,
        _max_page_len: u32,
        _meta: Arc<Meta>,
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
        _path: Option<PathBuf>,
        ext: Self::Extension,
    ) -> Self {
        let max_page_len = ext.config().max_edge_page_len();

        Self {
            segment: parking_lot::RwLock::new(MemEdgeSegment::new(
                segment_id,
                max_page_len,
                meta,
                ext.memory_tracker().clone(),
            ))
            .into(),
            segment_id,
            num_edges: AtomicU32::new(0),
            _ext: ext,
        }
    }

    fn segment_id(&self) -> usize {
        self.segment_id
    }

    fn edges_counter(&self) -> &AtomicU32 {
        &self.num_edges
    }

    fn num_updates(&self) -> usize {
        self.head().num_updates()
    }

    fn head(&self) -> parking_lot::RwLockReadGuard<'_, MemEdgeSegment> {
        self.segment.read_recursive()
    }

    fn head_arc(&self) -> ArcRwLockReadGuard<MemEdgeSegment> {
        self.segment.read_arc_recursive()
    }

    fn head_mut(&self) -> parking_lot::RwLockWriteGuard<'_, MemEdgeSegment> {
        self.segment.write()
    }

    fn head_mut_arc(&self) -> ArcRwLockWriteGuard<MemEdgeSegment> {
        self.segment.write_arc()
    }

    fn try_head_mut_arc(&self) -> Option<ArcRwLockWriteGuard<MemEdgeSegment>> {
        self.segment.try_write_arc()
    }

    fn set_dirty(&self, _dirty: bool) {}

    fn is_dirty(&self) -> bool {
        true
    }

    fn notify_write(
        &self,
        _head: impl DerefMut<Target = MemEdgeSegment>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn increment_num_edges(&self) -> u32 {
        self.num_edges.fetch_add(1, Ordering::Relaxed)
    }

    fn has_edge(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        head: impl Deref<Target = MemEdgeSegment>,
    ) -> bool {
        head.has_edge(edge_pos, layer_id)
    }

    fn immut_has_edge(&self, _edge_pos: LocalPOS, _layer_id: LayerId) -> bool {
        false
    }

    fn get_edge(
        &self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        head: impl Deref<Target = MemEdgeSegment>,
    ) -> Option<(VID, VID)> {
        head.get_edge(edge_pos, layer_id)
    }

    fn entry<'a>(
        &'a self,
        edge_pos: LocalPOS,
        _edge_ref: Option<EdgeRef>,
        dir: Dir,
    ) -> Self::Entry<'a> {
        MemEdgeEntry::new(edge_pos, self.head(), dir)
    }

    fn layer_entry<'a>(
        &'a self,
        edge_pos: LocalPOS,
        layer_id: LayerId,
        dir: Dir,
    ) -> Option<Self::Entry<'a>> {
        let head = self.head();
        let layer = head.as_ref().get(layer_id.0)?;

        layer
            .has_item(edge_pos)
            .then(|| MemEdgeEntry::new(edge_pos, head, dir))
    }

    fn locked(self: &Arc<Self>) -> Self::ArcLockedSegment {
        ArcLockedSegmentView {
            inner: self.head_arc(),
            num_edges: self.num_edges(),
        }
    }

    fn vacuum(&self, _head: impl DerefMut<Target = MemEdgeSegment>) -> Result<(), StorageError> {
        Ok(())
    }

    fn immut_lsn(&self) -> LSN {
        0
    }

    fn flush_with_head(
        &self,
        _head: impl DerefMut<Target = MemEdgeSegment>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn copy_to(&self, _dst: &Path) -> Result<(), StorageError> {
        Ok(())
    }

    fn check_metadata_immut(
        &self,
        _edge_pos: LocalPOS,
        _layer_id: LayerId,
        _prop_id: usize,
        _prop: PropRef,
    ) -> Result<(), StorageError> {
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::{
        Config,
        pages::{edge_page::writer::EdgeWriter, layer_counter::GraphStats},
        persist::strategy::NoOpStrategy,
    };
    use raphtory_api::core::entities::properties::{
        meta::{Meta, STATIC_GRAPH_LAYER_ID},
        prop::{Prop, PropType},
    };
    use raphtory_core::storage::timeindex::EventTime;

    fn create_test_segment() -> MemEdgeSegment {
        let meta = Arc::new(Meta::default());
        MemEdgeSegment::new(1, 100, meta, Arc::new(AtomicUsize::new(0)))
    }

    /// The reverse time indexes map times to positions, whatever order the positions were
    /// first written in: here position 4 is row 0 and position 1 is row 1.
    #[test]
    fn reverse_time_indexes_hold_positions() {
        let mut segment = create_test_segment();
        let layer = LayerId(1);
        let none = std::iter::empty::<(usize, Prop)>;
        segment.insert_edge_internal(1, LocalPOS(4), VID(0), VID(1), layer, none());
        segment.insert_edge_internal(2, LocalPOS(1), VID(2), VID(3), layer, none());
        segment.delete_edge_internal(3, LocalPOS(4), VID(0), VID(1), layer);
        let properties = segment.get_layer(layer).unwrap().properties();
        let additions: Vec<_> = properties
            .reverse_tindex_props()
            .map(|(t, pos)| (t.t(), pos))
            .collect();
        let deletions: Vec<_> = properties
            .reverse_tindex_events()
            .map(|(t, pos, _)| (t.t(), pos))
            .collect();
        assert_eq!(additions, vec![(1, LocalPOS(4)), (2, LocalPOS(1))]);
        assert_eq!(deletions, vec![(3, LocalPOS(4))]);
    }

    /// A memory segment answers from its reverse time indexes, exactly: additions,
    /// deletions or both in a window or before a time. Liveness is exact for a row without a
    /// deletion, and left to the check for one with both.
    #[test]
    fn memory_segment_answers_the_edge_primitives() {
        use crate::api::time_index::{EdgeIndexRows, EdgeUpdates, RowQuery, WindowRows};
        use roaring::RoaringBitmap;

        let mut segment = create_test_segment();
        let layer = LayerId(1);
        let none = std::iter::empty::<(usize, Prop)>;
        segment.insert_edge_internal(1, LocalPOS(4), VID(0), VID(1), layer, none());
        segment.insert_edge_internal(3, LocalPOS(1), VID(2), VID(3), layer, none());
        segment.insert_edge_internal(6, LocalPOS(6), VID(4), VID(5), layer, none());
        segment.insert_edge_internal(2, LocalPOS(2), VID(6), VID(7), layer, none());
        segment.delete_edge_internal(4, LocalPOS(4), VID(0), VID(1), layer);
        segment.insert_edge_internal(0, LocalPOS(3), VID(8), VID(9), layer, none());
        segment.delete_edge_internal(1, LocalPOS(3), VID(8), VID(9), layer);
        let locked = ArcLockedSegmentView {
            inner: Arc::new(parking_lot::RwLock::new(segment)).read_arc(),
            num_edges: 7,
        };
        let set = |positions: &[u32]| positions.iter().copied().collect::<RoaringBitmap>();
        let exact = |sure: &[u32]| WindowRows::exact(set(sure));
        let window = RowQuery::In(EventTime::start(2)..EventTime::start(6));
        let rows = |updates, layer, query: &RowQuery| locked.edge_rows(updates, layer, query);
        // the update at the start is in, the one at the end is not
        assert_eq!(rows(EdgeUpdates::Any, layer, &window), exact(&[1, 2, 4]));
        assert_eq!(rows(EdgeUpdates::Additions, layer, &window), exact(&[1, 2]));
        assert_eq!(rows(EdgeUpdates::Deletions, layer, &window), exact(&[4]));
        assert_eq!(rows(EdgeUpdates::Any, LayerId(0), &window), exact(&[]));
        let before = RowQuery::Before(EventTime::start(3));
        assert_eq!(
            rows(EdgeUpdates::Additions, layer, &before),
            exact(&[2, 3, 4])
        );
        assert_eq!(rows(EdgeUpdates::Deletions, layer, &before), exact(&[3]));
        // 3 is added and deleted before 3: which is last is left to the check
        let live = |t| locked.edges_live(layer, EventTime::start(t));
        let expected = |sure: &[u32], maybe: &[u32]| WindowRows {
            sure: set(sure),
            maybe: set(maybe),
        };
        assert_eq!(live(3), expected(&[2, 4], &[3]));
        assert_eq!(live(5), expected(&[1, 2], &[3, 4]));
        assert_eq!(
            locked.edges_live(LayerId(0), EventTime::start(5)),
            expected(&[], &[])
        );
    }

    #[test]
    fn test_insert_edge_internal_baseline() {
        let mut segment = create_test_segment();

        // Insert a few edges using insert_edge_internal
        segment.insert_edge_internal(
            EventTime::new(1, 0),
            LocalPOS(0),
            VID(1),
            VID(2),
            LayerId(0),
            vec![(0, Prop::from("test1"))],
        );

        segment.insert_edge_internal(
            EventTime::new(2, 1),
            LocalPOS(1),
            VID(3),
            VID(4),
            LayerId(0),
            vec![(0, Prop::from("test2"))],
        );

        segment.insert_edge_internal(
            EventTime::new(3, 2),
            LocalPOS(2),
            VID(5),
            VID(6),
            LayerId(0),
            vec![(0, Prop::from("test3"))],
        );

        // Verify edges exist
        assert!(segment.has_edge(LocalPOS(0), LayerId(0)));
        assert!(segment.has_edge(LocalPOS(1), LayerId(0)));
        assert!(segment.has_edge(LocalPOS(2), LayerId(0)));

        // Verify edge data
        assert_eq!(
            segment.get_edge(LocalPOS(0), LayerId(0)),
            Some((VID(1), VID(2)))
        );
        assert_eq!(
            segment.get_edge(LocalPOS(1), LayerId(0)),
            Some((VID(3), VID(4)))
        );
        assert_eq!(
            segment.get_edge(LocalPOS(2), LayerId(0)),
            Some((VID(5), VID(6)))
        );

        // Verify time length increased
        assert_eq!(segment.t_len(0), 3);

        let est_size_before = segment.est_size();
        // Replay an update that already exists, same (timestamp, event_id): the row is
        // appended to the column store, so the physical count grows, but the TCell
        // deduplicates it, so the distinct count must not.
        segment.insert_edge_internal(
            EventTime::new(3, 2),
            LocalPOS(2),
            VID(5),
            VID(6),
            LayerId(0),
            vec![(0, Prop::from("test3 again"))],
        );
        assert_eq!(segment.t_len(0), 3);

        // make sure the estimated size increases
        assert!(segment.est_size() > est_size_before);

        let est_size_before = segment.est_size();
        // a genuinely new event id at the same timestamp is a distinct update
        segment.insert_edge_internal(
            EventTime::new(3, 9),
            LocalPOS(2),
            VID(5),
            VID(6),
            LayerId(0),
            vec![(0, Prop::from("test3 later"))],
        );
        assert_eq!(segment.t_len(0), 4);
        // make sure the estimated size increases
        assert!(segment.est_size() > est_size_before);
    }

    #[test]
    fn est_size_changes() {
        let meta = Arc::new(Meta::default());
        let ext = NoOpStrategy::new(None, Config::default()).unwrap();
        let stats = GraphStats::new();
        let segment = EdgeSegmentView::new(1, meta.clone(), None, ext.clone());
        let head = segment.head_mut();
        let mut writer = EdgeWriter::new(head, &segment, &stats);
        assert_eq!(writer.head.est_size(), 0);
        writer.add_edge(
            EventTime::new(1, 0),
            LocalPOS(0),
            VID(1),
            VID(2),
            vec![(0, Prop::from("test"))],
            STATIC_GRAPH_LAYER_ID,
        );

        let est_size1 = writer.head.est_size();

        assert!(est_size1 > 0);
        writer.delete_edge(
            EventTime::new(2, 3),
            LocalPOS(0),
            VID(5),
            VID(3),
            STATIC_GRAPH_LAYER_ID,
        );

        let est_size2 = writer.head.est_size();

        assert!(
            est_size2 > est_size1,
            "Expected size to increase after deletion, but it did not."
        );

        // same edge insertion again to check size increase
        writer.add_edge(
            EventTime::new(3, 0),
            LocalPOS(1),
            VID(4),
            VID(6),
            vec![(0, Prop::from("test2"))],
            STATIC_GRAPH_LAYER_ID,
        );

        let est_size3 = writer.head.est_size();
        assert!(
            est_size3 > est_size2,
            "Expected size to increase after re-insertion, but it did not."
        );

        // Insert a static edge
        writer.add_static_edge(Some(LocalPOS(1)), 4, 6, false);

        let est_size4 = writer.head.est_size();
        assert_eq!(
            est_size4, est_size3,
            "Expected size to remain the same after static edge insertion, but it changed."
        );

        let prop_id = meta
            .metadata_mapper()
            .get_or_create_and_validate("a", PropType::U8)
            .unwrap()
            .inner();

        writer.update_c_props(
            LocalPOS(1),
            VID(4),
            VID(6),
            STATIC_GRAPH_LAYER_ID,
            [(prop_id, Prop::U8(2))],
        );

        let est_size5 = writer.head.est_size();
        assert!(
            est_size5 > est_size4,
            "Expected size to increase after updating properties, but it did not."
        );

        // update const properties for the other edge, hard to predict size change
        // segment.update_const_properties(LocalPOS(0), 1, 2, 0, [(prop_id, Prop::U8(3))]);

        // let est_size6 = segment.est_size();
        // assert!(
        //     est_size6 > est_size5,
        //     "Expected size to increase after updating properties for the other edge, but it did not."
        // );

        drop(writer);
        // global size should be the last size of the writer after drop
        assert_eq!(ext.memory_usage(), est_size5);
        drop(segment);
        // global size should be 0 after the segment is dropped
        assert_eq!(ext.memory_usage(), 0);
    }
}
