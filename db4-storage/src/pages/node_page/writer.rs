use crate::{
    LocalPOS,
    api::nodes::NodeSegmentOps,
    error::StorageError,
    pages::{layer_counter::GraphStats, resolve_pos},
    properties::WriteMode,
    segments::node::segment::MemNodeSegment,
    wal::LSN,
};
use drop_logging::drop_error;
use raphtory_api::{
    ArcRwLockWriteGuard,
    core::{
        entities::{
            EID, GID, LayerId, VID,
            edges::edge_ref::Dir,
            properties::{
                meta::{
                    DEFAULT_NODE_TYPE_ID, NODE_ID_PROP_ID, NODE_TYPE_PROP_ID, STATIC_GRAPH_LAYER_ID,
                },
                prop::{AsPropEntry, AsPropRef, Prop},
            },
        },
        storage::timeindex::EventTime,
    },
};
use raphtory_core::{
    entities::{ELID, GidRef},
    storage::timeindex::AsTime,
};
use std::ops::DerefMut;

#[derive(Debug)]
pub struct NodeWriter<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps> {
    pub head: MP,
    pub segment: &'a NS,
    pub graph_stats: &'a GraphStats,
    initial_est_size: usize,
}

impl<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps> NodeWriter<'a, MP, NS> {
    pub fn new(head: MP, segment: &'a NS, graph_stats: &'a GraphStats) -> Self {
        let initial_est_size = head.est_size();

        Self {
            head,
            segment,
            graph_stats,
            initial_est_size,
        }
    }

    pub fn free_capacity(&self) -> u32 {
        self.max_segment_len() - self.segment.num_nodes()
    }

    pub fn add_node(&mut self, gid: GID) -> Option<LocalPOS> {
        let pos = self.segment.reserve_pos()?;
        self.store_node_id(pos, gid);
        Some(pos)
    }

    pub fn add_outbound_edge(
        &mut self,
        t: Option<EventTime>,
        src_pos: LocalPOS,
        dst: VID,
        e_id: ELID,
    ) {
        self.add_outbound_edge_inner(t, src_pos, dst, e_id, WriteMode::Online, |layer_id| {
            self.graph_stats.increment(layer_id);
        });
    }

    pub fn add_static_outbound_edge(&mut self, src_pos: LocalPOS, dst: VID, e_id: EID) {
        self.add_outbound_edge_inner(
            None,
            src_pos,
            dst,
            e_id.into_layer_addition(STATIC_GRAPH_LAYER_ID, Dir::Out),
            WriteMode::Online,
            |layer_id| {
                self.graph_stats.increment(layer_id);
            },
        );
    }

    pub(crate) fn add_outbound_edge_inner(
        &mut self,
        t: Option<EventTime>,
        src_pos: LocalPOS,
        dst: VID,
        e_id: ELID,
        mode: WriteMode,
        mut layer_counter: impl FnMut(LayerId),
    ) {
        let src_pos = src_pos.into();
        let dst = dst.into();
        if let Some(t) = t {
            self.graph_stats.update_time(t.t());
        }
        let layer_id = e_id.layer();
        let (is_new_node, add) = self.head.add_outbound_edge(t, src_pos, dst, e_id, mode);
        self.head.increment_est_size(add);

        if is_new_node && !self.segment.has_node(src_pos, layer_id) {
            layer_counter(layer_id);
        }
    }

    pub fn add_inbound_edge(
        &mut self,
        t: Option<EventTime>,
        dst_pos: LocalPOS,
        src: VID,
        e_id: ELID,
    ) {
        self.add_inbound_edge_inner(t, dst_pos, src, e_id, WriteMode::Online, |layer| {
            self.graph_stats.increment(layer);
        });
    }

    pub fn add_static_inbound_edge(&mut self, dst_pos: LocalPOS, src: VID, e_id: EID) {
        self.add_inbound_edge_inner(
            None,
            dst_pos,
            src,
            e_id.into_layer_addition(STATIC_GRAPH_LAYER_ID, Dir::Into),
            WriteMode::Online,
            |layer| {
                self.graph_stats.increment(layer);
            },
        );
    }

    pub(crate) fn add_inbound_edge_inner(
        &mut self,
        t: Option<EventTime>,
        dst_pos: LocalPOS,
        src: VID,
        e_id: ELID,
        mode: WriteMode,
        mut layer_counter: impl FnMut(LayerId),
    ) {
        if let Some(t) = t {
            self.graph_stats.update_time(t.t());
        }

        let layer = e_id.layer();
        let dst_pos = dst_pos.into();
        let (is_new_node, add) = self.head.add_inbound_edge(t, dst_pos, src, e_id, mode);

        self.head.increment_est_size(add);

        if is_new_node && !self.segment.has_node(dst_pos, layer) {
            layer_counter(layer);
        }
    }

    pub fn add_props<P: AsPropRef>(
        &mut self,
        t: EventTime,
        pos: LocalPOS,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) {
        self.graph_stats.update_time(t.t());

        let (is_new_node, add) = self.head.add_props(t, pos, layer_id, props);
        self.head.increment_est_size(add);

        if is_new_node && !self.segment.has_node(pos, layer_id) {
            self.graph_stats.increment(layer_id);
        }
    }

    pub fn get_metadata(&self, pos: LocalPOS, layer_id: LayerId, prop_id: usize) -> Option<Prop> {
        self.head
            .get_metadata(pos, layer_id, prop_id)
            .or_else(|| self.segment.get_metadata_immut(pos, layer_id, prop_id))
    }

    pub fn segment_id(&self) -> usize {
        self.segment.segment_id()
    }

    pub fn max_segment_len(&self) -> u32 {
        self.segment.max_segment_len()
    }

    pub fn check_metadata<P: AsPropEntry>(
        &self,
        pos: LocalPOS,
        layer_id: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), StorageError> {
        for entry in props {
            let (prop_id, prop_ref) = entry.as_prop_entry();
            self.head
                .check_metadata(pos, layer_id, prop_id, prop_ref.clone())?;
            self.segment
                .check_metadata_immut(pos, layer_id, prop_id, prop_ref)?;
        }
        Ok(())
    }

    pub fn update_c_props<P: AsPropRef>(
        &mut self,
        pos: LocalPOS,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
    ) {
        self.update_c_props_inner(pos, layer_id, props, |layer_id| {
            self.graph_stats.increment(layer_id);
        });
    }

    pub(crate) fn update_c_props_inner<P: AsPropRef>(
        &mut self,
        pos: LocalPOS,
        layer_id: LayerId,
        props: impl IntoIterator<Item = (usize, P)>,
        mut layer_counter: impl FnMut(LayerId),
    ) {
        let (is_new_node, add) = self.head.update_metadata(pos, layer_id, props);
        self.head.increment_est_size(add);
        if is_new_node && !self.segment.has_node(pos, layer_id) {
            layer_counter(layer_id);
        }
    }

    pub fn update_timestamp(&mut self, t: EventTime, pos: LocalPOS, e_id: ELID) {
        self.update_timestamp_inner(t, pos, e_id, WriteMode::Online);
    }

    pub(crate) fn update_timestamp_inner(
        &mut self,
        t: EventTime,
        pos: LocalPOS,
        e_id: ELID,
        mode: WriteMode,
    ) {
        self.graph_stats.update_time(t.t());
        let add = self.head.update_timestamp(t, pos, e_id, mode);
        self.head.increment_est_size(add);
    }

    #[inline]
    pub fn get_out_edge(&self, pos: LocalPOS, dst: VID, layer_id: LayerId) -> Option<EID> {
        self.segment
            .get_out_edge(pos, dst, layer_id, self.head.deref())
    }

    pub fn get_inb_edge(&self, pos: LocalPOS, src: VID, layer_id: LayerId) -> Option<EID> {
        self.segment
            .get_inb_edge(pos, src, layer_id, self.head.deref())
    }

    pub fn store_node_id_and_node_type(
        &mut self,
        pos: LocalPOS,
        gid: Option<GidRef<'_>>,
        node_type: usize,
    ) {
        let node_type = (node_type != DEFAULT_NODE_TYPE_ID).then_some(node_type);

        self.update_c_props(
            pos,
            STATIC_GRAPH_LAYER_ID,
            node_info_as_props(gid, node_type),
        );
    }

    pub fn store_node_id(&mut self, pos: LocalPOS, gid: GID) {
        let gid = match gid {
            GID::U64(id) => Prop::U64(id),
            GID::Str(s) => Prop::str(s),
        };

        let props = [(NODE_ID_PROP_ID, gid)];
        self.update_c_props(pos, STATIC_GRAPH_LAYER_ID, props);
    }

    pub fn store_node_type(&mut self, pos: LocalPOS, node_type: usize) {
        if node_type == DEFAULT_NODE_TYPE_ID {
            return;
        }

        let props = [(NODE_TYPE_PROP_ID, Prop::U64(node_type as u64))];
        self.update_c_props(pos, STATIC_GRAPH_LAYER_ID, props);
    }

    pub fn update_deletion_time(&mut self, t: EventTime, node: LocalPOS, e_id: ELID) {
        self.update_timestamp(t, node, e_id);
    }

    pub fn increment_seg_num_nodes(&mut self) {
        self.segment.increment_num_nodes(self.head.max_page_len());
    }

    pub fn has_node(&self, node: LocalPOS, layer_id: LayerId) -> bool {
        self.head.has_node(node, layer_id) || self.segment.has_node(node, layer_id)
    }

    pub fn set_lsn(&mut self, lsn: LSN) {
        self.head.set_lsn(lsn);
    }

    #[inline(always)]
    pub fn resolve_pos(&self, node_id: VID) -> Option<LocalPOS> {
        let (page, pos) = resolve_pos(node_id, self.head.max_page_len());

        if page == self.head.segment_id() {
            Some(pos)
        } else {
            None
        }
    }
}

impl<'a, NS: NodeSegmentOps> NodeWriter<'a, ArcRwLockWriteGuard<MemNodeSegment>, NS> {
    pub fn unlocked<R>(&mut self, op: impl FnOnce() -> R) -> R {
        // Size tracking needs to be properly accounted for during unlocked
        // in case another writer acquires this segment.
        let delta = self.head.est_size() - self.initial_est_size;
        self.head.increment_global_memory_tracker(delta);
        let result = ArcRwLockWriteGuard::unlocked(&mut self.head, op);
        self.initial_est_size = self.head.est_size();
        result
    }
}

pub fn node_info_as_props(
    gid: Option<GidRef>,
    node_type: Option<usize>,
) -> impl Iterator<Item = (usize, Prop)> {
    gid.into_iter().map(|g| (NODE_ID_PROP_ID, g.into())).chain(
        node_type
            .into_iter()
            .map(|nt| (NODE_TYPE_PROP_ID, Prop::U64(nt as u64))),
    )
}

impl<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps> Drop
    for NodeWriter<'a, MP, NS>
{
    fn drop(&mut self) {
        let delta = self.head.est_size() - self.initial_est_size;
        self.head.increment_global_memory_tracker(delta);
        let head = self.head.deref_mut();

        if let Err(err) = self.segment.notify_write(head) {
            drop_error!("Failed to persist node page: {err}")
        }
    }
}

/// Holds writers for src and dst node segments when adding an edge.
/// If both nodes are in the same segment, `dst` is `None` and `src` is used for both.
pub struct NodeWriters<'a, MP: DerefMut<Target = MemNodeSegment>, NS: NodeSegmentOps> {
    pub src: NodeWriter<'a, MP, NS>,
    pub dst: Option<NodeWriter<'a, MP, NS>>,
}

impl<'a, MP: DerefMut<Target = MemNodeSegment>, NS: NodeSegmentOps> NodeWriters<'a, MP, NS> {
    pub fn src(&mut self) -> &mut NodeWriter<'a, MP, NS> {
        &mut self.src
    }

    pub fn dst(&mut self) -> &mut NodeWriter<'a, MP, NS> {
        self.dst.as_mut().unwrap_or(&mut self.src)
    }

    pub fn set_lsn(&mut self, lsn: LSN) {
        self.src.set_lsn(lsn);

        if let Some(dst) = &mut self.dst {
            dst.set_lsn(lsn);
        }
    }
}
