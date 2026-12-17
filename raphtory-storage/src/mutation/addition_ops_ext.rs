use crate::{
    durability_ops::DurabilityOps,
    graph::{graph::Immutable, nodes::node_storage_ops::NodeStorageOps},
    mutation::{
        addition_ops::{
            GraphMutationOps, InternalAdditionOps, MetadataMutationOps, PropertyMutationOps,
        },
        EdgeWriterT, GraphPropWriterT, MutationError, NodeTypeIndexWriterT, NodeWriterT,
        NodeWritersT,
    },
    recovery_ops::RecoveryOps,
};
use db4_graph::{TemporalGraph, WriteLockedGraph};
use raphtory_api::{
    core::{
        entities::{
            edges::edge_ref::{Dir, EdgeRef},
            properties::{
                meta::{
                    Meta, DEFAULT_NODE_TYPE_ID, NODE_TYPE_PROP_ID, RESERVED_PROP_PREFIX,
                    STATIC_GRAPH_LAYER_ID,
                },
                prop::{AsPropEntry, Prop, PropType, PropUnwrap},
            },
            GidType, LayerId,
        },
        storage::dict_mapper::MaybeNew,
    },
    ArcRwLockWriteGuard,
};
use raphtory_core::{
    entities::{
        nodes::node_ref::{AsNodeRef, NodeRef},
        GidRef, EID, GID, VID,
    },
    storage::timeindex::EventTime,
};
use storage::{
    api::nodes::{NodeEntryOps, NodeSegmentOps},
    error::StorageError,
    pages::{node_page::writer::NodeWriters, resolve_pos},
    persist::{config::ConfigOps, strategy::PersistenceStrategy},
    properties::props_meta_writer::PropsMetaWriter,
    resolver::{GIDResolverOps, Initialiser, MaybeInit},
    segments::{graph_prop::segment::MemGraphPropSegment, node::segment::MemNodeSegment},
    transaction::TransactionGuard,
    wal::LSN,
    ControlFile, Extension, LocalPOS, Wal,
};

pub struct AtomicAddEdge<'a> {
    src: MaybeNew<VID>,
    dst: MaybeNew<VID>,
    eid: MaybeNew<EID>,
    edge_writer: EdgeWriterT<'a>,
    node_writers: NodeWritersT<'a>,
}

impl<'a> PropertyMutationOps for AtomicAddEdge<'a> {
    fn update_properties(
        &mut self,
        t: EventTime,
        layer: LayerId,
        props: impl IntoIterator<Item = (usize, Prop)>,
    ) {
        self.add_edge_into_layer(
            t,
            self.src.inner(),
            self.dst.inner(),
            self.eid,
            layer,
            props,
        );
    }
}

impl<'a> MetadataMutationOps for AtomicAddEdge<'a> {
    fn check_metadata<P: AsPropEntry>(
        &self,
        layer: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), MutationError> {
        let pos = self
            .edge_writer
            .resolve_pos(self.eid.inner())
            .expect("eid should match writer for AtomicAddEdge");
        Ok(self.check_metadata(pos, layer, props)?)
    }

    fn update_metadata(&mut self, layer: LayerId, props: impl IntoIterator<Item = (usize, Prop)>) {
        let pos = self
            .edge_writer
            .resolve_pos(self.eid.inner())
            .expect("eid should match writer for AtomicAddEdge");
        self.update_metadata_at(pos, self.src.inner(), self.dst.inner(), layer, props)
    }
}

impl<'a> AtomicAddEdge<'a> {
    pub fn internal_delete_edge(&mut self, t: EventTime, layer: LayerId) {
        self.delete_edge_from_layer(t, self.src.inner(), self.dst.inner(), self.eid, layer);
    }

    pub fn src(&self) -> MaybeNew<VID> {
        self.src
    }

    pub fn dst(&self) -> MaybeNew<VID> {
        self.dst
    }

    pub fn eid(&self) -> MaybeNew<EID> {
        self.eid
    }

    pub fn set_lsn(&mut self, lsn: LSN) {
        self.node_writers.set_lsn(lsn);
        self.edge_writer.set_lsn(lsn);
    }

    pub fn add_edge_into_layer(
        &mut self,
        t: EventTime,
        src: VID,
        dst: VID,
        edge: MaybeNew<EID>,
        layer: LayerId,
        props: impl IntoIterator<Item = (usize, Prop)>,
    ) {
        let src = src.into();
        let dst = dst.into();
        let e_id = edge.inner();

        let (_, src_pos) = resolve_pos(src, self.node_writers.src().head.max_page_len());
        let (_, dst_pos) = resolve_pos(dst, self.node_writers.dst().head.max_page_len());

        let edge_max_page_len = self
            .edge_writer
            .head
            .get_or_create_layer(layer)
            .max_page_len();
        let (_, edge_pos) = resolve_pos(e_id, edge_max_page_len);

        self.edge_writer
            .add_edge(t, edge_pos, src, dst, props, layer);

        let edge_id = edge.inner();
        let out_edge_lid = edge_id.into_layer_addition(layer, Dir::Out);
        let inb_edge_lid = edge_id.into_layer_addition(layer, Dir::Into);

        if edge.is_new()
            || self
                .node_writers
                .src()
                .get_out_edge(src_pos, dst, layer)
                .is_none()
        {
            self.node_writers
                .src()
                .add_outbound_edge(Some(t), src_pos, dst, out_edge_lid);
            self.node_writers
                .dst()
                .add_inbound_edge(Some(t), dst_pos, src, inb_edge_lid);
        }

        self.node_writers
            .src()
            .update_timestamp(t, src_pos, out_edge_lid);
        self.node_writers
            .dst()
            .update_timestamp(t, dst_pos, inb_edge_lid);
    }

    pub fn delete_edge_from_layer(
        &mut self,
        t: EventTime,
        src: VID,
        dst: VID,
        edge: MaybeNew<EID>,
        layer: LayerId,
    ) {
        let src = src.into();
        let dst = dst.into();
        let e_id = edge.inner();

        let (_, src_pos) = resolve_pos(src, self.node_writers.src().head.max_page_len());
        let (_, dst_pos) = resolve_pos(dst, self.node_writers.dst().head.max_page_len());

        let edge_max_page_len = self
            .edge_writer
            .head
            .get_or_create_layer(layer)
            .max_page_len();
        let (_, edge_pos) = resolve_pos(e_id, edge_max_page_len);

        self.edge_writer.delete_edge(t, edge_pos, src, dst, layer);

        let edge_id = edge.inner();

        if layer > STATIC_GRAPH_LAYER_ID {
            let outbound_elid = edge_id.into_layer_deletion(layer, Dir::Out);
            let inbound_elid = edge_id.into_layer_deletion(layer, Dir::Into);

            if edge.is_new()
                || self
                    .node_writers
                    .src()
                    .get_out_edge(src_pos, dst, layer)
                    .is_none()
            {
                self.node_writers
                    .src()
                    .add_outbound_edge(Some(t), src_pos, dst, outbound_elid);

                self.node_writers
                    .dst()
                    .add_inbound_edge(Some(t), dst_pos, src, inbound_elid);
            }

            self.node_writers
                .src()
                .update_deletion_time(t, src_pos, outbound_elid);

            self.node_writers
                .dst()
                .update_deletion_time(t, dst_pos, inbound_elid);
        }
    }

    fn check_metadata<P: AsPropEntry>(
        &self,
        pos: LocalPOS,
        layer: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), StorageError> {
        self.edge_writer.check_metadata(pos, layer, props)
    }

    fn update_metadata_at(
        &mut self,
        pos: LocalPOS,
        src: VID,
        dst: VID,
        layer: LayerId,
        props: impl IntoIterator<Item = (usize, Prop)>,
    ) {
        self.edge_writer.update_c_props(pos, src, dst, layer, props)
    }
}

pub struct AtomicUpdateEdge<'a> {
    pos: LocalPOS,
    src: VID,
    dst: VID,
    writer: EdgeWriterT<'a>,
}

impl<'a> MetadataMutationOps for AtomicUpdateEdge<'a> {
    fn check_metadata<P: AsPropEntry>(
        &self,
        layer: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), MutationError> {
        Ok(self.writer.check_metadata(self.pos, layer, props)?)
    }

    fn update_metadata(&mut self, layer: LayerId, props: impl IntoIterator<Item = (usize, Prop)>) {
        self.writer
            .update_c_props(self.pos, self.src, self.dst, layer, props)
    }
}

impl<'a> AtomicUpdateEdge<'a> {
    pub fn set_lsn(&mut self, lsn: LSN) {
        self.writer.set_lsn(lsn)
    }
}

#[derive(Debug)]
pub struct AtomicAddNode<'a> {
    vid: MaybeNew<VID>,
    type_index_writer: NodeTypeIndexWriterT<'a>,
    node_writer: NodeWriterT<'a>,
}

impl<'a> PropertyMutationOps for AtomicAddNode<'a> {
    fn update_properties(
        &mut self,
        t: EventTime,
        layer: LayerId,
        props: impl IntoIterator<Item = (usize, Prop)>,
    ) {
        let pos = self.local_pos();
        self.node_writer.add_props(t, pos, layer, props)
    }
}

impl<'a> MetadataMutationOps for AtomicAddNode<'a> {
    fn check_metadata<P: AsPropEntry>(
        &self,
        layer: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), MutationError> {
        let pos = self.local_pos();
        Ok(self.node_writer.check_metadata(pos, layer, props)?)
    }

    fn update_metadata(&mut self, layer: LayerId, props: impl IntoIterator<Item = (usize, Prop)>) {
        let pos = self.local_pos();
        self.node_writer.update_c_props(pos, layer, props)
    }
}

impl<'a> AtomicAddNode<'a> {
    pub fn new(
        vid: MaybeNew<VID>,
        type_index_writer: NodeTypeIndexWriterT<'a>,
        node_writer: NodeWriterT<'a>,
    ) -> Self {
        Self {
            vid,
            type_index_writer,
            node_writer,
        }
    }

    pub fn can_set_type(&self) -> bool {
        self.vid.is_new() || self.get_type() == DEFAULT_NODE_TYPE_ID
    }

    pub fn get_type(&self) -> usize {
        self.node_writer
            .get_metadata(self.local_pos(), STATIC_GRAPH_LAYER_ID, NODE_TYPE_PROP_ID)
            .into_u64()
            .map(|u| u as usize)
            .unwrap_or(DEFAULT_NODE_TYPE_ID)
    }

    pub fn store_node_id(&mut self, gid: GID) {
        self.node_writer.store_node_id(self.local_pos(), gid);
    }

    pub fn set_type(&mut self, node_type: usize) {
        let pos = self.local_pos();
        self.node_writer.store_node_type(pos, node_type);

        if node_type != DEFAULT_NODE_TYPE_ID {
            self.type_index_writer.insert(node_type, self.vid.inner());
        }
    }

    pub fn node(&self) -> MaybeNew<VID> {
        self.vid
    }

    pub fn set_lsn(&mut self, lsn: LSN) {
        self.node_writer.head.set_lsn(lsn)
    }

    fn local_pos(&self) -> LocalPOS {
        let (_, pos) = resolve_pos(self.vid.inner(), self.node_writer.head.max_page_len());
        pos
    }
}

impl<'a> PropertyMutationOps for GraphPropWriterT<'a> {
    fn update_properties(
        &mut self,
        t: EventTime,
        layer: LayerId,
        props: impl IntoIterator<Item = (usize, Prop)>,
    ) {
        assert_eq!(layer, MemGraphPropSegment::DEFAULT_LAYER); // TODO: graph properties should support layers
        self.add_properties(t, props)
    }
}

impl<'a> MetadataMutationOps for GraphPropWriterT<'a> {
    fn check_metadata<P: AsPropEntry>(
        &self,
        layer: LayerId,
        props: impl Iterator<Item = P>,
    ) -> Result<(), MutationError> {
        assert_eq!(layer, MemGraphPropSegment::DEFAULT_LAYER); // TODO: graph properties should support layers
        Ok(self.check_metadata_inner(props)?)
    }

    fn update_metadata(&mut self, layer: LayerId, props: impl IntoIterator<Item = (usize, Prop)>) {
        assert_eq!(layer, MemGraphPropSegment::DEFAULT_LAYER); // TODO: graph properties should support layers
        self.update_metadata_inner(props)
    }
}

impl GraphMutationOps for TemporalGraph {
    fn resolve_layer(&self, layer: Option<&str>) -> MaybeNew<LayerId> {
        let id = self.edge_meta().get_or_create_layer_id(layer);
        // TODO: we replicate the layer id in the node meta as well, perhaps layer meta should be common
        if id.is_new() {
            self.node_meta().layer_meta().set_id(
                self.edge_meta().layer_meta().get_name(id.inner().0),
                id.inner().0,
            );
        }
        id
    }

    fn atomic_add_edge(
        &self,
        src: NodeRef,
        dst: NodeRef,
        e_id: Option<EID>,
    ) -> Result<AtomicAddEdge<'_>, MutationError> {
        let nodes = self.storage().nodes();

        let (src_init, dst_init) = match (src, dst) {
            (NodeRef::Internal(src_id), NodeRef::Internal(dst_id)) => {
                (MaybeInit::VID(src_id), Some(MaybeInit::VID(dst_id)))
            }
            (NodeRef::Internal(src_id), NodeRef::External(dst_gid)) => (
                MaybeInit::VID(src_id),
                Some(self.gid_resolver.get_or_init(dst_gid)?),
            ),
            (NodeRef::External(src_gid), NodeRef::Internal(dst_id)) => (
                self.gid_resolver.get_or_init(src_gid)?,
                Some(MaybeInit::VID(dst_id)),
            ),
            (NodeRef::External(src_gid), NodeRef::External(dst_gid)) => {
                // make sure both ids are of the correct type before modifying anything
                self.gid_resolver.validate_gids([src_gid, dst_gid])?;
                // resolve the smaller id first to avoid deadlocks when adding the same edge
                // in both directions
                match src_gid.cmp(&dst_gid) {
                    std::cmp::Ordering::Less => (
                        self.gid_resolver.get_or_init(src_gid)?,
                        Some(self.gid_resolver.get_or_init(dst_gid)?),
                    ),
                    std::cmp::Ordering::Equal => (self.gid_resolver.get_or_init(src_gid)?, None),
                    std::cmp::Ordering::Greater => {
                        let dst_init = self.gid_resolver.get_or_init(dst_gid)?;
                        (self.gid_resolver.get_or_init(src_gid)?, Some(dst_init))
                    }
                }
            }
        };
        let dst_init = dst_init.filter(|dst_init| dst_init != &src_init);

        match (src_init, dst_init) {
            (src_init, None) => {
                // self-loop
                match src_init {
                    MaybeInit::VID(vid) => {
                        let (src_chunk, src_pos) = nodes.resolve_pos(vid);
                        let mut existing_eid = e_id;
                        loop {
                            // wait on the node writer first, we are not holding any other lock
                            let mut node_writer = nodes.writer(src_chunk);
                            if existing_eid.is_none() {
                                // could have been added since we last had the lock
                                existing_eid =
                                    node_writer.get_out_edge(src_pos, vid, STATIC_GRAPH_LAYER_ID);
                            }
                            match existing_eid {
                                Some(existing_eid) => {
                                    if let Some(edge_writer) =
                                        self.storage().edges().try_writer(existing_eid)
                                    {
                                        break Ok(AtomicAddEdge {
                                            src: MaybeNew::Existing(vid),
                                            dst: MaybeNew::Existing(vid),
                                            eid: MaybeNew::Existing(existing_eid),
                                            edge_writer,
                                            node_writers: NodeWriters {
                                                src: node_writer,
                                                dst: None,
                                            },
                                        });
                                    }
                                }
                                None => {
                                    if let Some(mut edge_writer) =
                                        self.storage().edges().try_free_writer()
                                    {
                                        let new_pos =
                                            edge_writer.add_static_edge(None, vid, vid, false);
                                        let new_eid = new_pos.as_eid(
                                            edge_writer.segment_id(),
                                            edge_writer.max_segment_len(),
                                        );
                                        node_writer.add_static_inbound_edge(src_pos, vid, new_eid);
                                        node_writer.add_static_outbound_edge(src_pos, vid, new_eid);
                                        break Ok(AtomicAddEdge {
                                            src: MaybeNew::Existing(vid),
                                            dst: MaybeNew::Existing(vid),
                                            eid: MaybeNew::New(new_eid),
                                            edge_writer,
                                            node_writers: NodeWriters {
                                                src: node_writer,
                                                dst: None,
                                            },
                                        });
                                    }
                                }
                            }
                        }
                    }
                    MaybeInit::Init(init) => {
                        let (mut node_writer, mut edge_writer) = loop {
                            let node_writer = nodes.free_writer(1);
                            if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                                break (node_writer, edge_writer);
                            }
                        };

                        let pos = node_writer
                            .add_node(init.gid().to_owned())
                            .expect("free writer should have at least reserved capacity");
                        let vid = pos.as_vid(
                            node_writer.segment_id(),
                            node_writer.segment.max_segment_len(),
                        );
                        let new_pos = edge_writer.add_static_edge(None, vid, vid, false);
                        let new_eid =
                            new_pos.as_eid(edge_writer.segment_id(), edge_writer.max_segment_len());
                        node_writer.add_static_inbound_edge(pos, vid, new_eid);
                        node_writer.add_static_outbound_edge(pos, vid, new_eid);
                        init.init(vid)?;
                        Ok(AtomicAddEdge {
                            src: MaybeNew::New(vid),
                            dst: MaybeNew::New(vid),
                            eid: MaybeNew::New(new_eid),
                            edge_writer,
                            node_writers: NodeWriters {
                                src: node_writer,
                                dst: None,
                            },
                        })
                    }
                }
            }
            (MaybeInit::Init(src_init), Some(MaybeInit::Init(dst_init))) => {
                // both nodes new, add them to the same segment
                let (mut node_writer, mut edge_writer) = loop {
                    let node_writer = nodes.free_writer(2);
                    if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                        break (node_writer, edge_writer);
                    }
                };

                let src_pos = node_writer
                    .add_node(src_init.gid().to_owned())
                    .expect("free writer should have at least reserved capacity");
                let dst_pos = node_writer
                    .add_node(dst_init.gid().to_owned())
                    .expect("free writer should have at least reserved capacity");
                let src_id =
                    src_pos.as_vid(node_writer.segment_id(), node_writer.max_segment_len());
                let dst_id =
                    dst_pos.as_vid(node_writer.segment_id(), node_writer.max_segment_len());

                let edge_pos = edge_writer.add_static_edge(None, src_id, dst_id, false);
                let eid = edge_pos.as_eid(edge_writer.segment_id(), edge_writer.max_segment_len());
                node_writer.add_static_inbound_edge(dst_pos, src_id, eid);
                node_writer.add_static_outbound_edge(src_pos, dst_id, eid);

                src_init.init(src_id)?;
                dst_init.init(dst_id)?;

                Ok(AtomicAddEdge {
                    src: MaybeNew::New(src_id),
                    dst: MaybeNew::New(dst_id),
                    eid: MaybeNew::New(eid),
                    edge_writer,
                    node_writers: NodeWriters {
                        src: node_writer,
                        dst: None,
                    },
                })
            }
            (MaybeInit::Init(src_init), Some(MaybeInit::VID(dst_id))) => {
                let (dst_chunk, dst_pos) = nodes.resolve_pos(dst_id);
                let (mut node_writers, mut edge_writer) = loop {
                    let dst_writer = nodes.writer(dst_chunk);
                    if dst_writer.free_capacity() > 0 {
                        if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                            break Some((
                                NodeWriters {
                                    src: dst_writer,
                                    dst: None,
                                },
                                edge_writer,
                            ));
                        }
                    } else {
                        break None;
                    }
                }
                .unwrap_or_else(|| loop {
                    let src_writer = nodes.free_writer(1);
                    if let Some(dst_writer) = nodes.try_writer(dst_chunk) {
                        if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                            break (
                                NodeWriters {
                                    src: src_writer,
                                    dst: Some(dst_writer),
                                },
                                edge_writer,
                            );
                        }
                    }
                });
                let src_pos = node_writers
                    .src()
                    .add_node(src_init.gid().to_owned())
                    .expect("free writer should have at least reserved capacity");
                let src_id = src_pos.as_vid(
                    node_writers.src().segment_id(),
                    node_writers.src().max_segment_len(),
                );

                let edge_pos = edge_writer.add_static_edge(None, src_id, dst_id, false);
                let eid = edge_pos.as_eid(edge_writer.segment_id(), edge_writer.max_segment_len());

                node_writers
                    .src()
                    .add_static_outbound_edge(src_pos, dst_id, eid);

                node_writers
                    .dst()
                    .add_static_inbound_edge(dst_pos, src_id, eid);

                src_init.init(src_id)?;
                Ok(AtomicAddEdge {
                    src: MaybeNew::New(src_id),
                    dst: MaybeNew::Existing(dst_id),
                    eid: MaybeNew::New(eid),
                    edge_writer,
                    node_writers,
                })
            }
            (MaybeInit::VID(src_id), Some(MaybeInit::Init(dst_init))) => {
                let (src_chunk, src_pos) = nodes.resolve_pos(src_id);
                let (mut node_writers, mut edge_writer) = loop {
                    let src_writer = nodes.writer(src_chunk);
                    if src_writer.free_capacity() > 0 {
                        if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                            break Some((
                                NodeWriters {
                                    src: src_writer,
                                    dst: None,
                                },
                                edge_writer,
                            ));
                        }
                    } else {
                        break None;
                    }
                }
                .unwrap_or_else(|| loop {
                    let dst_writer = nodes.free_writer(1);
                    if let Some(src_writer) = nodes.try_writer(src_chunk) {
                        if let Some(edge_writer) = self.storage().edges().try_free_writer() {
                            break (
                                NodeWriters {
                                    src: src_writer,
                                    dst: Some(dst_writer),
                                },
                                edge_writer,
                            );
                        }
                    }
                });
                let dst_pos = node_writers
                    .dst()
                    .add_node(dst_init.gid().to_owned())
                    .expect("free writer should have at least reserved capacity");
                let dst_id = dst_pos.as_vid(
                    node_writers.dst().segment_id(),
                    node_writers.dst().max_segment_len(),
                );

                let edge_pos = edge_writer.add_static_edge(None, src_id, dst_id, false);
                let eid = edge_pos.as_eid(edge_writer.segment_id(), edge_writer.max_segment_len());

                node_writers
                    .src()
                    .add_static_outbound_edge(src_pos, dst_id, eid);
                node_writers
                    .dst()
                    .add_static_inbound_edge(dst_pos, src_id, eid);

                dst_init.init(dst_id)?;
                Ok(AtomicAddEdge {
                    src: MaybeNew::New(src_id),
                    dst: MaybeNew::Existing(dst_id),
                    eid: MaybeNew::New(eid),
                    edge_writer,
                    node_writers,
                })
            }
            (MaybeInit::VID(src_id), Some(MaybeInit::VID(dst_id))) => {
                let (src_chunk, src_pos) = nodes.resolve_pos(src_id);
                let (dst_chunk, dst_pos) = nodes.resolve_pos(dst_id);
                let mut existing_eid = e_id;
                if src_chunk == dst_chunk {
                    loop {
                        let mut node_writer = nodes.writer(src_chunk);
                        if existing_eid.is_none() {
                            // could have been added since we last had the lock
                            existing_eid =
                                node_writer.get_out_edge(src_pos, dst_id, STATIC_GRAPH_LAYER_ID);
                        }
                        match existing_eid {
                            Some(existing_eid) => {
                                if let Some(edge_writer) =
                                    self.storage().edges().try_writer(existing_eid)
                                {
                                    break Ok(AtomicAddEdge {
                                        src: MaybeNew::Existing(src_id),
                                        dst: MaybeNew::Existing(dst_id),
                                        eid: MaybeNew::Existing(existing_eid),
                                        edge_writer,
                                        node_writers: NodeWriters {
                                            src: node_writer,
                                            dst: None,
                                        },
                                    });
                                }
                            }
                            None => {
                                if let Some(mut edge_writer) =
                                    self.storage().edges().try_free_writer()
                                {
                                    let new_pos =
                                        edge_writer.add_static_edge(None, src_id, dst_id, false);
                                    let new_eid = new_pos.as_eid(
                                        edge_writer.segment_id(),
                                        edge_writer.max_segment_len(),
                                    );
                                    node_writer.add_static_inbound_edge(dst_pos, src_id, new_eid);
                                    node_writer.add_static_outbound_edge(src_pos, dst_id, new_eid);
                                    break Ok(AtomicAddEdge {
                                        src: MaybeNew::Existing(src_id),
                                        dst: MaybeNew::Existing(dst_id),
                                        eid: MaybeNew::New(new_eid),
                                        edge_writer,
                                        node_writers: NodeWriters {
                                            src: node_writer,
                                            dst: None,
                                        },
                                    });
                                }
                            }
                        }
                    }
                } else {
                    loop {
                        let (mut src_writer, mut dst_writer) = if src_chunk < dst_chunk {
                            let src_writer = nodes.writer(src_chunk);
                            let dst_writer = match nodes.try_writer(dst_chunk) {
                                Some(dst_writer) => dst_writer,
                                None => continue,
                            };
                            (src_writer, dst_writer)
                        } else {
                            let dst_writer = nodes.writer(dst_chunk);
                            let src_writer = match nodes.try_writer(src_chunk) {
                                Some(src_writer) => src_writer,
                                None => continue,
                            };
                            (src_writer, dst_writer)
                        };
                        if existing_eid.is_none() {
                            // could have been added since we last had the lock
                            existing_eid =
                                src_writer.get_out_edge(src_pos, dst_id, STATIC_GRAPH_LAYER_ID);
                        }
                        match existing_eid {
                            Some(existing_eid) => {
                                if let Some(edge_writer) =
                                    self.storage().edges().try_writer(existing_eid)
                                {
                                    break Ok(AtomicAddEdge {
                                        src: MaybeNew::Existing(src_id),
                                        dst: MaybeNew::Existing(dst_id),
                                        eid: MaybeNew::Existing(existing_eid),
                                        edge_writer,
                                        node_writers: NodeWriters {
                                            src: src_writer,
                                            dst: Some(dst_writer),
                                        },
                                    });
                                }
                            }
                            None => {
                                if let Some(mut edge_writer) =
                                    self.storage().edges().try_free_writer()
                                {
                                    let new_pos =
                                        edge_writer.add_static_edge(None, src_id, dst_id, false);
                                    let new_eid = new_pos.as_eid(
                                        edge_writer.segment_id(),
                                        edge_writer.max_segment_len(),
                                    );
                                    src_writer.add_static_outbound_edge(src_pos, dst_id, new_eid);
                                    dst_writer.add_static_inbound_edge(dst_pos, src_id, new_eid);

                                    break Ok(AtomicAddEdge {
                                        src: MaybeNew::Existing(src_id),
                                        dst: MaybeNew::Existing(dst_id),
                                        eid: MaybeNew::New(new_eid),
                                        edge_writer,
                                        node_writers: NodeWriters {
                                            src: src_writer,
                                            dst: Some(dst_writer),
                                        },
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn atomic_update_edge(&self, edge: EdgeRef) -> AtomicUpdateEdge<'_> {
        let writer = self.storage().edges().writer(edge.pid());
        let pos = writer
            .resolve_pos(edge.pid())
            .expect("resolve should not fail for writer matching eid");

        AtomicUpdateEdge {
            pos,
            src: edge.src(),
            dst: edge.dst(),
            writer,
        }
    }

    fn atomic_add_node(
        &self,
        node: NodeRef,
        node_type: Option<&str>,
        fail_if_exists: bool,
    ) -> Result<AtomicAddNode<'_>, MutationError> {
        // Deadlock safety: node type index must be locked before node segments.
        let type_index = self.storage().node_type_index();
        let type_index_writer = NodeTypeIndexWriterT::new_shared(type_index.as_ref())?;

        let node_vid = match node {
            NodeRef::Internal(vid) => vid,
            NodeRef::External(gid) => match self.gid_resolver.get_or_init(gid)? {
                MaybeInit::VID(vid) => vid,
                MaybeInit::Init(init) => {
                    let mut node_writer = self.storage().nodes().free_writer(1);
                    let pos = node_writer
                        .add_node(init.gid().to_owned())
                        .expect("free segment should have reserved space");
                    // This is a new node, reserve a pos and fill in node data.
                    let vid = pos.as_vid(node_writer.segment_id(), node_writer.max_segment_len());

                    init.init(vid)?;

                    let mut atomic =
                        AtomicAddNode::new(MaybeNew::New(vid), type_index_writer, node_writer);

                    if let Some(node_type) = node_type {
                        let node_type_id = self
                            .node_meta()
                            .get_or_create_node_type_id(node_type)
                            .inner();

                        atomic.set_type(node_type_id);
                    }

                    return Ok(atomic);
                }
            },
        };

        if fail_if_exists {
            let node_gid = match node.as_gid_ref() {
                Some(gid) => gid.to_owned(),
                None => self
                    .storage()
                    .nodes()
                    .node(node_vid)
                    .as_ref()
                    .id()
                    .to_owned(),
            };
            return Err(MutationError::NodeExistsError(node_gid));
        }

        let (segment_id, _) = self.storage().nodes().resolve_pos(node_vid);
        let node_writer = self.storage().nodes().writer(segment_id);

        let mut atomic =
            AtomicAddNode::new(MaybeNew::Existing(node_vid), type_index_writer, node_writer);

        // The node already exists, set or validate the given node type.
        if let Some(node_type) = node_type {
            if atomic.can_set_type() {
                let node_type_id = self
                    .node_meta()
                    .get_or_create_node_type_id(node_type)
                    .inner();

                atomic.set_type(node_type_id);
            } else {
                self.node_meta()
                    .get_node_type_id(node_type)
                    .filter(|&node_type_id| atomic.get_type() == node_type_id)
                    .ok_or(MutationError::NodeTypeError)?;
            }
        }

        Ok(atomic)
    }

    unsafe fn bulk_load_resolve_node(
        &self,
        id: GidRef<'_>,
    ) -> Result<(MaybeNew<VID>, Option<ArcRwLockWriteGuard<MemNodeSegment>>), MutationError> {
        let vid = match self.gid_resolver.get(id) {
            Some(vid) => (MaybeNew::Existing(vid), None),
            None => {
                let (seg, pos, new_locks) = self.storage().nodes().reserve_free_pos();
                let new_vid = pos.as_vid(seg, self.extension().config().max_node_page_len());
                self.gid_resolver.set(id, new_vid)?;
                (MaybeNew::New(new_vid), new_locks)
            }
        };
        Ok(vid)
    }

    fn validate_props<'a, PN: AsRef<str> + 'a, P: Into<Prop>>(
        &self,
        is_static: bool,
        meta: &'a Meta,
        props: impl IntoIterator<Item = (PN, P)>,
    ) -> Result<PropsMetaWriter<'a, PN>, MutationError> {
        let props = props.into_iter().map(|(name, prop)| (name, prop.into()));
        let writer = if is_static {
            PropsMetaWriter::constant(meta, props)?
        } else {
            PropsMetaWriter::temporal(meta, props)?
        };
        for name in writer.new_names() {
            check_new_prop_name(name.as_ref())?;
        }
        Ok(writer)
    }

    fn read_event_id(&self) -> usize {
        self.storage().read_event_id()
    }

    fn set_event_id(&self, event_id: usize) {
        self.storage().set_event_id(event_id);
    }

    fn next_event_id(&self) -> usize {
        self.storage().next_event_id()
    }

    fn reserve_event_ids(&self, num_ids: usize) -> usize {
        self.storage().reserve_event_ids(num_ids)
    }

    fn set_max_event_id(&self, value: usize) -> usize {
        self.storage().set_max_event_id(value)
    }

    fn set_node(&self, gid: GidRef, vid: VID) -> Result<(), MutationError> {
        Ok(self.gid_resolver.set(gid, vid)?)
    }

    fn resolve_graph_property(
        &self,
        prop: &str,
        dtype: PropType,
        is_static: bool,
    ) -> Result<MaybeNew<usize>, MutationError> {
        resolve_prop(self.graph_props_meta(), prop, dtype, is_static)
    }

    fn resolve_node_property(
        &self,
        prop: &str,
        dtype: PropType,
        is_static: bool,
    ) -> Result<MaybeNew<usize>, MutationError> {
        resolve_prop(self.node_meta(), prop, dtype, is_static)
    }

    fn resolve_edge_property(
        &self,
        prop: &str,
        dtype: PropType,
        is_static: bool,
    ) -> Result<MaybeNew<usize>, MutationError> {
        resolve_prop(self.edge_meta(), prop, dtype, is_static)
    }

    fn atomic_update_graph_props(&self) -> GraphPropWriterT<'_> {
        self.storage().graph_props().writer()
    }

    fn id_type(&self) -> Option<GidType> {
        self.gid_resolver.dtype()
    }
}

/// The id of property `prop` in `meta`, which is created if it doesn't exist yet.
fn resolve_prop(
    meta: &Meta,
    prop: &str,
    dtype: PropType,
    is_static: bool,
) -> Result<MaybeNew<usize>, MutationError> {
    if meta.get_prop_id(prop, is_static).is_none() {
        check_new_prop_name(prop)?;
    }
    Ok(meta.resolve_prop_id(prop, dtype, is_static)?)
}

/// Errors if `name`, the name of a property to create, has the reserved prefix.
fn check_new_prop_name(name: &str) -> Result<(), MutationError> {
    if name.starts_with(RESERVED_PROP_PREFIX) {
        Err(MutationError::ReservedPropName(name.to_owned()))
    } else {
        Ok(())
    }
}

impl InternalAdditionOps for TemporalGraph {
    fn write_lock(&self) -> Result<WriteLockedGraph<'_, Extension>, MutationError> {
        let bulk_load = self.storage().bulk_load_exclusive_arc();

        // Prevent bulk loads on an outdated graph.
        if bulk_load.outdated {
            return Err(StorageError::Outdated.into());
        }

        Ok(WriteLockedGraph::new(self, bulk_load))
    }

    fn mutable(&self) -> Result<&TemporalGraph, Immutable> {
        Ok(self)
    }
}

impl DurabilityOps for TemporalGraph {
    fn transaction_manager(&self) -> Result<TransactionGuard<'_>, MutationError> {
        let bulk_load = self.storage().try_bulk_load_shared()?;

        // Prevent writes on an outdated graph.
        if bulk_load.outdated {
            return Err(StorageError::Outdated.into());
        }

        Ok(TransactionGuard::new(&self.transaction_manager, bulk_load))
    }

    fn wal(&self) -> Result<&Wal, MutationError> {
        Ok(self.extension().wal())
    }

    fn control_file(&self) -> Result<&ControlFile, MutationError> {
        Ok(self.extension().control_file())
    }
}

impl RecoveryOps for TemporalGraph {}
