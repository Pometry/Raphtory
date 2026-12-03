use super::{node_page::writer::NodeWriter, resolve_pos};
use crate::{
    LocalPOS,
    api::{
        node_type_index::NodeTypeIndexOps,
        nodes::{LockedNSSegment, NodeEntryOps, NodeSegmentOps},
    },
    error::StorageError,
    pages::{
        SegmentCounts,
        edge_page::writer::EdgeWriter,
        layer_counter::GraphStats,
        locked::nodes::{WriteLockedNodeSegment, WriteLockedNodeSegments},
        row_group_par_iter,
    },
    persist::{config::ConfigOps, strategy::PersistenceStrategy},
    segments::{
        edge::segment::MemEdgeSegment,
        free_segment_slots::{FreeSegmentSlots, N},
        node::segment::MemNodeSegment,
    },
};
use parking_lot::RwLock;
use raphtory_api::{
    ArcRwLockWriteGuard,
    core::{
        entities::{GidType, LayerId, properties::meta::Meta},
        storage::dict_mapper::MaybeNew,
    },
};
use raphtory_core::{
    entities::{EID, VID},
    storage::timeindex::AsTime,
};
use rayon::prelude::*;
use std::{
    collections::HashMap,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicU32},
};

pub fn type_index_path(nodes_path: impl AsRef<Path>) -> PathBuf {
    nodes_path.as_ref().join("type_index")
}

#[derive(Debug)]
pub struct NodeStorageInner<NS, EXT>
where
    EXT: PersistenceStrategy<NS = NS>,
{
    segments: boxcar::Vec<Arc<NS>>,
    stats: Arc<GraphStats>,
    type_index: Arc<EXT::NTI>,

    /// Contains ids of segments that can accomodate new nodes.
    free_segments: FreeSegmentSlots,

    path: Option<PathBuf>,
    node_meta: Arc<Meta>,
    edge_meta: Arc<Meta>,
    ext: EXT,
}

#[derive(Debug)]
pub struct ReadLockedNodeStorage<NS, EXT>
where
    NS: NodeSegmentOps<Extension = EXT>,
    EXT: PersistenceStrategy<NS = NS>,
{
    storage: Arc<NodeStorageInner<NS, EXT>>,
    segments: Box<[NS::ArcLockedSegment]>,
}

impl<NS: NodeSegmentOps<Extension = EXT>, EXT: PersistenceStrategy<NS = NS>>
    ReadLockedNodeStorage<NS, EXT>
{
    pub fn node_ref(
        &self,
        node: impl Into<VID>,
    ) -> <<NS as NodeSegmentOps>::ArcLockedSegment as LockedNSSegment>::EntryRef<'_> {
        let (segment_id, pos) = self.storage.resolve_pos(node);
        let segment = &self.segments[segment_id];
        segment.entry_ref(pos)
    }

    pub fn try_node_ref(
        &self,
        node: VID,
    ) -> Option<<<NS as NodeSegmentOps>::ArcLockedSegment as LockedNSSegment>::EntryRef<'_>> {
        let (segment_id, pos) = self.storage.resolve_pos(node);
        let segment = &self.segments.get(segment_id)?;
        if pos.0 < segment.num_nodes() {
            Some(segment.entry_ref(pos))
        } else {
            None
        }
    }

    pub fn len(&self) -> usize {
        self.storage.num_nodes()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(
        &self,
    ) -> impl Iterator<
        Item = <<NS as NodeSegmentOps>::ArcLockedSegment as LockedNSSegment>::EntryRef<'_>,
    > + '_ {
        self.segments
            .iter()
            .flat_map(move |segment| segment.iter_entries())
    }

    pub fn segment_counts(&self) -> SegmentCounts<VID> {
        SegmentCounts::new(
            self.storage.max_segment_len(),
            self.segments.iter().map(|seg| seg.num_nodes()),
        )
    }

    pub fn par_iter(
        &self,
    ) -> impl ParallelIterator<
        Item = <<NS as NodeSegmentOps>::ArcLockedSegment as LockedNSSegment>::EntryRef<'_>,
    > + '_ {
        self.segments
            .par_iter()
            .flat_map(move |segment| segment.par_iter_entries())
    }

    pub fn row_groups_par_iter(
        &self,
    ) -> impl IndexedParallelIterator<Item = (usize, impl Iterator<Item = VID> + '_)> {
        let max_actual_seg_len = self
            .segments
            .iter()
            .map(|seg| seg.num_nodes())
            .max()
            .unwrap_or(0);

        row_group_par_iter(
            self.storage.max_segment_len() as usize,
            self.segments.len(),
            self.storage.max_segment_len(),
            max_actual_seg_len,
        )
        .map(|(s_id, iter)| (s_id, iter.filter(|vid| self.has_vid(*vid))))
    }

    fn has_vid(&self, vid: VID) -> bool {
        let (segment_id, pos) = self.storage.resolve_pos(vid);
        segment_id < self.segments.len() && pos.0 < self.segments[segment_id].num_nodes()
    }

    #[inline(always)]
    pub fn storage(&self) -> &NodeStorageInner<NS, EXT> {
        &self.storage
    }

    #[inline(always)]
    pub fn segments(&self) -> &[NS::ArcLockedSegment] {
        &self.segments
    }
}

impl<NS: NodeSegmentOps<Extension = EXT>, EXT: PersistenceStrategy<NS = NS>>
    NodeStorageInner<NS, EXT>
{
    pub fn prop_meta(&self) -> &Arc<Meta> {
        &self.node_meta
    }

    pub fn node_type_index(&self) -> &Arc<EXT::NTI> {
        &self.type_index
    }

    pub fn num_layers(&self) -> usize {
        self.stats.len()
    }

    pub fn num_nodes(&self) -> usize {
        self.stats.get(LayerId(0))
    }

    // FIXME: this should be called by the high level APIs on layer filter
    pub fn layer_num_nodes(&self, layer_id: usize) -> usize {
        self.stats.get(LayerId(layer_id))
    }

    pub fn stats(&self) -> &Arc<GraphStats> {
        &self.stats
    }

    pub fn segments_iter(&self) -> impl Iterator<Item = &NS> {
        let count = self.segments.count();
        (0..count).map(|id| {
            self.get_segment(id)
                .expect("segment should exist given count")
                .deref()
        })
    }

    pub fn free_segments(&self) -> &FreeSegmentSlots {
        &self.free_segments
    }

    pub fn node_entries(&self) -> impl Iterator<Item = SegmentLockedNodeEntry<NS, EXT>> {
        let count = self.segments.count();
        (0..count).flat_map(|id| {
            let ns = self
                .get_segment(id)
                .expect("segment should exist given count");
            let locked = Arc::new(ns.locked());
            (0..locked.num_nodes()).map(LocalPOS).map(
                move |pos| SegmentLockedNodeEntry::<NS, EXT> {
                    locked: locked.clone(),
                    pos,
                },
            )
        })
    }

    pub fn num_segments(&self) -> usize {
        self.segments.count()
    }

    pub fn t_len(&self) -> usize {
        self.segments.iter().map(|(_, page)| page.t_len()).sum()
    }

    pub fn segments_par_iter(&self) -> impl ParallelIterator<Item = &NS> {
        let len = self.segments.count();
        (0..len)
            .into_par_iter()
            .filter_map(|idx| self.segments.get(idx).map(|seg| seg.deref()))
    }

    pub fn nodes_path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Return the position of the chunk and the position within the chunk
    pub fn resolve_pos(&self, i: impl Into<VID>) -> (usize, LocalPOS) {
        resolve_pos(i.into(), self.max_segment_len())
    }

    pub fn max_segment_len(&self) -> u32 {
        self.ext.config().max_node_page_len()
    }
}

pub struct SegmentLockedNodeEntry<
    NS: NodeSegmentOps<Extension = EXT>,
    EXT: PersistenceStrategy<NS = NS>,
> {
    pos: LocalPOS,
    locked: Arc<NS::ArcLockedSegment>,
}

impl<'a, NS: NodeSegmentOps<Extension = EXT>, EXT: PersistenceStrategy<NS = NS>> NodeEntryOps<'a>
    for SegmentLockedNodeEntry<NS, EXT>
{
    type Ref<'b>
        = <NS::ArcLockedSegment as LockedNSSegment>::EntryRef<'b>
    where
        'a: 'b,
        Self: 'b;

    fn as_ref<'b>(&'b self) -> Self::Ref<'b>
    where
        'a: 'b,
    {
        self.locked.entry_ref(self.pos)
    }
}

impl<NS: NodeSegmentOps<Extension = EXT>, EXT: PersistenceStrategy<NS = NS>>
    NodeStorageInner<NS, EXT>
{
    pub fn new(
        path: Option<PathBuf>,
        node_meta: Arc<Meta>,
        edge_meta: Arc<Meta>,
        ext: EXT,
    ) -> Result<Self, StorageError> {
        let type_index_path = path.as_ref().map(type_index_path);
        let type_index = EXT::NTI::new(type_index_path.as_deref(), ext.clone())?;

        Self::new_with_type_index(path, type_index, node_meta, edge_meta, ext)
    }

    fn new_with_type_index(
        path: Option<PathBuf>,
        type_index: EXT::NTI,
        node_meta: Arc<Meta>,
        edge_meta: Arc<Meta>,
        ext: EXT,
    ) -> Result<Self, StorageError> {
        if let Some(path) = path.as_deref() {
            std::fs::create_dir_all(path)?;
        }

        let free_segments = FreeSegmentSlots::default();
        let segments = boxcar::Vec::new();
        for _ in 0..free_segments.num_slots() {
            segments.push_with(|segment_id| {
                Arc::new(NS::new(
                    segment_id,
                    node_meta.clone(),
                    edge_meta.clone(),
                    path.clone(),
                    ext.clone(),
                ))
            });
        }

        let empty = Self {
            segments,
            stats: GraphStats::new().into(),
            type_index: Arc::new(type_index),
            free_segments,
            path,
            node_meta,
            edge_meta,
            ext,
        };

        let layer_mapper = empty.node_meta.layer_meta();
        let prop_mapper = empty.node_meta.temporal_prop_mapper();
        let metadata_mapper = empty.node_meta.metadata_mapper();

        if layer_mapper.num_fields() > 0
            || prop_mapper.num_fields() > 0
            || metadata_mapper.num_fields() > 0
        {
            // need to write a segment to ensure the metadata is preserved on reload
            let segment = empty.wait_for_segment(0); // always should have at least one segment
            let mut head = segment.head_mut();

            if prop_mapper.num_fields() > 0 {
                head.get_or_create_layer(LayerId(0))
                    .properties_mut()
                    .set_has_properties()
            }

            segment.set_dirty(true);
        }

        Ok(empty)
    }

    pub fn locked(self: &Arc<Self>) -> ReadLockedNodeStorage<NS, EXT> {
        let segments = self
            .segments_iter()
            .map(|segment| segment.locked())
            .collect::<Box<_>>();

        ReadLockedNodeStorage {
            storage: self.clone(),
            segments,
        }
    }

    pub fn write_locked<'a>(&'a self) -> WriteLockedNodeSegments<'a, NS> {
        WriteLockedNodeSegments::new(
            self.segments
                .iter()
                .map(|(segment_id, page)| {
                    WriteLockedNodeSegment::new(
                        segment_id,
                        &self.stats,
                        self.max_segment_len(),
                        page.as_ref(),
                        page.head_mut_arc(),
                    )
                })
                .collect(),
        )
    }

    /// Create segments until there are `new_len`, returning them locked.
    pub fn grow_locked(&self, new_len: usize) -> Vec<ArcRwLockWriteGuard<MemNodeSegment>> {
        let mut new_segments = Vec::new();

        while self.segments.count() < new_len {
            new_segments.push(self.push_new_segment());
        }

        new_segments
    }

    pub fn is_dirty(&self) -> bool {
        self.segments.iter().any(|(_, segment)| segment.is_dirty())
    }

    /// Select a segment using `row` as a hint and reserve a row in it.
    ///
    /// Also returns the segments this created, write-locked before they were published.
    ///
    /// Only use with `WriteLockedGraph`!
    pub fn reserve_free_pos(
        &self,
    ) -> (usize, LocalPOS, Option<ArcRwLockWriteGuard<MemNodeSegment>>) {
        let slot = self.free_segments.slot();
        let maybe_free_page = {
            let segment_id = *slot.read_recursive();
            let page = self.segments.get(segment_id);

            page.and_then(|page| {
                self.reserve_segment_row(page)
                    .map(|pos| (page.segment_id(), LocalPOS(pos), None))
            })
        };

        if let Some(reserved_pos) = maybe_free_page {
            reserved_pos
        } else {
            // not lucky, go wait on your slot
            let mut slot = slot.write();
            let segment = self.wait_for_segment(*slot);
            match self.reserve_segment_row(segment) {
                Some(pos) => (*slot, LocalPOS(pos), None),
                None => {
                    let guard = self.push_new_segment();
                    let segment_id = guard.segment_id();
                    let segment = self.wait_for_segment(segment_id);
                    let pos = self
                        .reserve_segment_row(segment)
                        .expect("new segment should not be full");
                    *slot = segment_id;
                    (segment_id, LocalPOS(pos), Some(guard))
                }
            }
        }
    }

    /// Get a free writer for inserting a new node if it can be acquired without waiting.
    ///
    /// The segment should at least have `free_capacity` free rows. If we manage to acquire a segment
    /// lock and it has fewer rows available, it is replaced and the new free segment is returned instead (marked as new)
    pub fn try_free_writer<'a>(
        &'a self,
        free_capacity: u32,
    ) -> Option<NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS>> {
        assert!(
            free_capacity <= self.max_segment_len(),
            "Cannot reserve more rows than segment capacity!"
        );
        let mut slot = self.free_segments.slot().try_write()?;
        let segment = self.wait_for_segment(*slot);
        let guard = segment.try_head_mut_arc()?;
        if segment.num_nodes() <= self.max_segment_len() - free_capacity {
            Some(NodeWriter::new(guard, segment, self.stats()))
        } else {
            //existing segment is full and needs to be replaced
            let new_guard = self.push_new_segment();
            let segment = self.wait_for_segment(new_guard.segment_id());
            *slot = new_guard.segment_id();
            Some(NodeWriter::new(new_guard, segment, self.stats()))
        }
    }

    /// Get a free writer for inserting a new node.
    ///
    /// The segment should at least have `free_capacity` free rows, if we manage to acquire a segment
    /// lock and it has fewer rows available, it is replaced and the new free segment is returned instead
    pub fn free_writer<'a>(
        &'a self,
        free_capacity: u32,
    ) -> NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS> {
        assert!(
            free_capacity <= self.max_segment_len(),
            "Cannot reserve more rows than segment capacity!"
        );
        let mut slot = self.free_segments.slot().write();
        let segment = self.wait_for_segment(*slot);
        let guard = segment.head_mut_arc();
        if segment.num_nodes() <= self.max_segment_len() - free_capacity {
            NodeWriter::new(guard, segment, self.stats())
        } else {
            //existing segment is full and needs to be replaced
            let new_guard = self.push_new_segment();
            let segment = self.wait_for_segment(new_guard.segment_id());
            *slot = new_guard.segment_id();
            NodeWriter::new(new_guard, segment, self.stats())
        }
    }

    /// Find a free segment and reserve `num_rows` in that segment.
    /// Returns the reserved position and a locked writer for that segment.
    ///
    /// **Deadlock safety:** do not hold any node segment locks when calling this function other
    /// than the `existing_full_segment` guard passed in!
    pub fn reserve_and_lock_segment(
        &self,
        num_rows: u32,
        existing_full_segment: Option<&mut NodeWriter<ArcRwLockWriteGuard<MemNodeSegment>, NS>>,
    ) -> (
        LocalPOS,
        NodeWriter<'_, ArcRwLockWriteGuard<MemNodeSegment>, NS>,
    ) {
        // Important invariants to be upheld:
        //
        // 1. Do not hold segment locks when acquiring the free_segments slot! (Deadlock)
        // 2. Node segment locks should always be acquired in segment id order! (Deadlock)
        // 3. Before reserving new rows, the segment lock has to be acquired and cannot be released until the rows are initialised!
        //
        // If 3. is violated, this will leak uninitialised nodes into the graph!

        let (mut slot, writer_and_row) = match existing_full_segment {
            Some(existing_writer) => {
                // need to unlock the existing writer before acquiring free segment slot
                let existing_segment_id = existing_writer.segment.segment_id();
                let (slot, mut writer_and_row) = existing_writer.unlocked(|| {
                    let slot = self.free_segments.slot().write();
                    let free_segment_id = *slot;

                    if existing_segment_id <= free_segment_id {
                        // node segment lock order: relock existing writer before acquiring segment!
                        (slot, None)
                    } else {
                        // node segment lock order: get free writer before relocking existing segment!
                        let writer = self.writer(free_segment_id);
                        let row = self.reserve_segment_rows(writer.segment, num_rows);
                        (slot, Some((writer, row)))
                    }
                });

                let free_segment_id = *slot;
                if existing_segment_id < free_segment_id {
                    let writer = self.writer(free_segment_id);
                    let row = self.reserve_segment_rows(writer.segment, num_rows);
                    writer_and_row = Some((writer, row));
                }

                (slot, writer_and_row)
            }
            None => {
                let slot = self.free_segments.slot().write();
                let writer = self.writer(*slot);
                let row = self.reserve_segment_rows(writer.segment, num_rows);
                (slot, Some((writer, row)))
            }
        };

        match writer_and_row {
            None | Some((_, None)) => {
                // The free segment is full, push a new locked free segment before
                // releasing the slot lock.
                let guard = self.push_new_segment();

                *slot = guard.segment_id();

                let writer = self.arc_writer(guard);

                let local_pos = self
                    .reserve_segment_rows(writer.segment, num_rows)
                    .expect("new segment should never be full");

                (LocalPOS(local_pos), writer)
            }
            Some((writer, Some(local_pos))) => (LocalPOS(local_pos), writer),
        }
    }

    /// Reserves a single row in the given segment and returns the position if successful.
    /// Returns `None` if the segment is full.
    pub fn reserve_segment_row(&self, segment: &NS) -> Option<u32> {
        self.reserve_segment_rows(segment, 1)
    }

    /// Reserves `rows` in the given segment and returns the position if successful.
    /// Returns `None` if the segment is full.
    fn reserve_segment_rows(&self, segment: &NS, rows: u32) -> Option<u32> {
        increment_and_clamp(segment.nodes_counter(), rows, self.max_segment_len())
    }

    /// Push a new segment.
    ///
    /// Write-locks the segment before it is published and returns its guard.
    fn push_new_segment(&self) -> ArcRwLockWriteGuard<MemNodeSegment> {
        let mut guard = None;

        self.segments.push_with(|segment_id| {
            let segment = Arc::new(NS::new(
                segment_id,
                self.node_meta.clone(),
                self.edge_meta.clone(),
                self.path.clone(),
                self.ext.clone(),
            ));
            guard = Some(segment.head_mut_arc());
            segment
        });

        guard.expect("guard should be set in push")
    }

    pub fn node<'a>(&'a self, node: impl Into<VID>) -> NS::Entry<'a> {
        let (segment_id, pos) = self.resolve_pos(node);
        let node_page = self
            .get_segment(segment_id)
            .expect("Internal error: page not found");
        node_page.entry(pos)
    }

    pub fn try_node(&self, node: VID) -> Option<NS::Entry<'_>> {
        let (segment_id, pos) = self.resolve_pos(node);
        let node_page = self.segments.get(segment_id)?;
        if pos.0 < node_page.num_nodes() {
            Some(node_page.entry(pos))
        } else {
            None
        }
    }

    /// get a writer for an existing segment
    #[inline(always)]
    pub fn writer<'a>(
        &'a self,
        segment_id: usize,
    ) -> NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS> {
        let segment = self.wait_for_segment(segment_id);
        let head = segment.head_mut_arc();
        NodeWriter::new(head, segment, &self.stats)
    }

    #[inline(always)]
    pub fn arc_writer<'a>(
        &'a self,
        head: ArcRwLockWriteGuard<MemNodeSegment>,
    ) -> NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS> {
        let segment = self.wait_for_segment(head.segment_id());
        NodeWriter::new(head, segment, &self.stats)
    }

    /// try to get a writer for an existing segment (None if the segment is read-locked currently)
    pub fn try_writer<'a>(
        &'a self,
        segment_id: usize,
    ) -> Option<NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS>> {
        let segment = self.wait_for_segment(segment_id);
        let head = segment.try_head_mut_arc()?;
        Some(NodeWriter::new(head, segment, &self.stats))
    }

    pub fn id_type(&self) -> Option<GidType> {
        self.node_meta
            .metadata_mapper()
            .d_types()
            .first()
            .and_then(GidType::from_prop_type)
    }

    pub fn load(
        path: impl AsRef<Path>,
        edge_meta: Arc<Meta>,
        ext: EXT,
    ) -> Result<Self, StorageError> {
        let path = path.as_ref();
        let type_index_path = type_index_path(path);
        let max_page_len = ext.config().max_node_page_len();
        let node_meta = Arc::new(Meta::new_for_nodes());

        if !path.exists() {
            return Self::new(Some(path.to_path_buf()), node_meta, edge_meta, ext.clone());
        }

        let type_index = EXT::NTI::load(type_index_path, ext.clone())?;

        let mut segments = std::fs::read_dir(path)?
            .par_bridge()
            .filter_map(|entry| {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(e) => return Some(Err(e.into())),
                };

                let is_dir = match entry.file_type() {
                    Ok(file_type) => file_type.is_dir(),
                    Err(err) => return Some(Err(err.into())),
                };

                if !is_dir {
                    return None;
                }

                // Ignore directories that aren't segments.
                let segment_id = entry
                    .path()
                    .file_stem()
                    .and_then(|name| name.to_str().and_then(|name| name.parse::<usize>().ok()))?;

                Some(
                    NS::load(
                        segment_id,
                        node_meta.clone(),
                        edge_meta.clone(),
                        path,
                        ext.clone(),
                    )
                    .map(|segment| (segment_id, segment)),
                )
            })
            .collect::<Result<HashMap<_, _>, _>>()?;

        let Some(max_segment) = segments.keys().copied().max() else {
            // Empty directory, no segments to load.
            return Self::new_with_type_index(
                Some(path.to_path_buf()),
                type_index,
                node_meta,
                edge_meta,
                ext,
            );
        };

        // Segments flush independently, so ids below max may be missing on disk.
        let segments = (0..=max_segment)
            .map(|segment_id| {
                let segment = if let Some(segment) = segments.remove(&segment_id) {
                    segment
                } else {
                    NS::new(
                        segment_id,
                        node_meta.clone(),
                        edge_meta.clone(),
                        Some(path.to_path_buf()),
                        ext.clone(),
                    )
                };

                Arc::new(segment)
            })
            .collect::<boxcar::Vec<_>>();

        let mut layer_counts = vec![];

        for (_, segment) in segments.iter() {
            for layer_id in 0..segment.num_layers() {
                let count = segment.layer_count(LayerId(layer_id)) as usize;

                if layer_counts.len() <= layer_id {
                    layer_counts.resize(layer_id + 1, 0);
                }

                layer_counts[layer_id] += count;
            }
        }

        let earliest = segments
            .iter()
            .filter_map(|(_, segment)| segment.earliest().filter(|t| t.t() != i64::MAX))
            .map(|t| t.t())
            .min()
            .unwrap_or(i64::MAX);

        let latest = segments
            .iter()
            .filter_map(|(_, segment)| segment.latest().filter(|t| t.t() != i64::MIN))
            .map(|t| t.t())
            .max()
            .unwrap_or(i64::MIN);

        let mut free_segments = segments
            .iter()
            .filter_map(|(_, segment)| {
                let len = segment.num_nodes();

                if len < max_page_len {
                    Some(RwLock::new(segment.segment_id()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        // ensure we have sufficiently many free segments (if the graph had more, keep all of them so
        // they can fill up)
        if free_segments.len() < *N {
            free_segments.resize_with(*N, || {
                let segment_id = segments.push_with(|segment_id| {
                    Arc::new(NS::new(
                        segment_id,
                        node_meta.clone(),
                        edge_meta.clone(),
                        Some(path.to_path_buf()),
                        ext.clone(),
                    ))
                });
                let lock = RwLock::new(segment_id);
                lock
            });
        }

        let stats = GraphStats::load(layer_counts, earliest, latest);

        Ok(Self {
            segments,
            free_segments: free_segments.into(),
            path: Some(path.to_path_buf()),
            stats: stats.into(),
            type_index: Arc::new(type_index),
            node_meta,
            edge_meta,
            ext,
        })
    }

    pub fn get_edge(&self, src: VID, dst: VID, layer_id: LayerId) -> Option<EID> {
        let (src_chunk, src_pos) = self.resolve_pos(src);
        if src_chunk >= self.segments.count() {
            return None;
        }
        let src_page = &self.segments[src_chunk];
        src_page.get_out_edge(src_pos, dst, layer_id, src_page.head())
    }

    pub fn get_segment(&self, segment_id: usize) -> Option<&Arc<NS>> {
        self.segments.get(segment_id).or_else(|| {
            let count = self.segments.count();
            if segment_id < count {
                // Another thread has allocated the segment, wait for it to be added.
                Some(self.wait_for_segment(segment_id))
            } else {
                None
            }
        })
    }

    pub fn wait_for_segment(&self, segment_id: usize) -> &Arc<NS> {
        loop {
            if let Some(segment) = self.segments.get(segment_id) {
                return segment;
            } else {
                // Wait for the segment to be created.
                std::thread::yield_now();
            }
        }
    }

    pub(crate) fn segment_counts(&self) -> SegmentCounts<VID> {
        SegmentCounts::new(
            self.max_segment_len(),
            self.segments_iter().map(|seg| seg.num_nodes()),
        )
    }

    pub(crate) fn flush(&self) -> Result<(), StorageError> {
        self.segments_par_iter()
            .try_for_each(|segment| segment.flush())?;

        let head = self.type_index.head_exclusive();
        self.type_index.flush(head)
    }

    /// Copy flushed data into `dst`.
    pub fn copy_to(&self, dst: &Path) -> Result<(), StorageError> {
        std::fs::create_dir_all(dst)?;

        self.segments_par_iter().try_for_each(|segment| {
            let segment_dst = dst.join(segment.segment_id().to_string());
            segment.copy_to(&segment_dst)
        })?;

        self.type_index.copy_to(&type_index_path(dst))
    }
}

/// Atomically increments `counter` and returns the previous value, but only if the result stays
/// within bounds.
/// If the result exceeds `limit`, leaves the counter unchanged and returns `None`.
pub fn increment_and_clamp(counter: &AtomicU32, increment: u32, limit: u32) -> Option<u32> {
    counter
        .try_update(
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
            |current| {
                let updated = current + increment;
                if updated <= limit {
                    Some(updated)
                } else {
                    None
                }
            },
        )
        .ok()
}

#[cfg(test)]
mod test {
    use crate::{
        Extension, Layer,
        api::nodes::NodeSegmentOps,
        persist::{config::BaseConfig, strategy::PersistenceStrategy},
    };
    use std::{sync::mpsc, thread, time::Duration};

    #[test]
    fn reserve_with_full_segment_does_not_wait() {
        let (sender_1_main, receiver_1_main) = mpsc::channel();
        let (sender_2_main, receiver_2_main) = mpsc::channel();

        thread::spawn(move || {
            let config = BaseConfig::default()
                .with_max_node_page_len(2)
                .with_max_edge_page_len(1);
            let ext = Extension::new(None, config).unwrap();
            let graph = Layer::new(None, ext).unwrap();

            let nodes = graph.nodes();
            // fill up all segments
            for segment in nodes.segments_iter() {
                while nodes.reserve_segment_row(segment).is_some() {}
            }

            let (sender_1_2, receiver_1_2) = mpsc::channel();
            let (sender_2_1, receiver_2_1) = mpsc::channel();

            thread::scope(move |scope| {
                scope.spawn(move || {
                    let guard = nodes.segments[1].head_mut_arc();
                    let mut full = nodes.arc_writer(guard);
                    sender_1_2.send(()).unwrap(); // signal other thread to proceed
                    receiver_2_1
                        .recv_timeout(Duration::from_secs(5))
                        .expect("initial lock acquisition should not deadlock");
                    sender_1_2.send(()).unwrap(); // other thread can proceed as well
                    let (_, writer) = nodes.reserve_and_lock_segment(1, Some(&mut full));
                    sender_1_main.send(writer.segment.segment_id()).unwrap();
                });

                scope.spawn(move || {
                    let guard = nodes.segments[0].head_mut_arc();
                    let mut full = nodes.arc_writer(guard);
                    sender_2_1.send(()).unwrap(); // signal other thread to proceed
                    receiver_1_2
                        .recv_timeout(Duration::from_secs(5))
                        .expect("initial lock acquisition should not deadlock");
                    receiver_1_2
                        .recv_timeout(Duration::from_secs(5))
                        .expect("expected signal to proceed");
                    thread::sleep(Duration::from_millis(1)); // should be enough to ensure that the other thread gets the first slot
                    let (_, writer) = nodes.reserve_and_lock_segment(1, Some(&mut full));
                    sender_2_main.send(writer.segment.segment_id()).unwrap();
                });
            });
        });

        receiver_1_main
            .recv_timeout(Duration::from_secs(10))
            .expect("writer 1 should not deadlock");
        receiver_2_main
            .recv_timeout(Duration::from_secs(10))
            .expect("writer 2 should not deadlock");
    }
}
