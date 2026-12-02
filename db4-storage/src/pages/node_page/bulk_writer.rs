use std::ops::DerefMut;

use raphtory_api::core::entities::properties::{
    meta::{NODE_ID_PROP_ID, STATIC_GRAPH_LAYER_ID},
    prop::Prop,
};
use raphtory_core::{
    entities::{EID, ELID, GID, LayerId, VID},
    storage::timeindex::AsTime,
};

use crate::{
    LocalPOS, api::nodes::NodeSegmentOps, pages::node_page::writer::NodeWriter,
    properties::WriteMode, segments::node::segment::MemNodeSegment,
};

#[derive(Debug)]
pub struct BulkNodeWriter<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps> {
    node_writer: NodeWriter<'a, MP, NS>,
    layers: Vec<usize>,
}

impl<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps>
    From<NodeWriter<'a, MP, NS>> for BulkNodeWriter<'a, MP, NS>
{
    fn from(value: NodeWriter<'a, MP, NS>) -> Self {
        Self {
            node_writer: value,
            layers: Vec::new(),
        }
    }
}

impl<'a, MP: DerefMut<Target = MemNodeSegment> + 'a, NS: NodeSegmentOps>
    BulkNodeWriter<'a, MP, NS>
{
    #[inline]
    pub fn get_out_edge(&self, pos: LocalPOS, dst: VID, layer_id: LayerId) -> Option<EID> {
        self.node_writer.get_out_edge(pos, dst, layer_id)
    }

    #[inline(always)]
    pub fn resolve_pos(&self, node_id: VID) -> Option<LocalPOS> {
        self.node_writer.resolve_pos(node_id)
    }

    #[inline(always)]
    pub fn add_static_outbound_edge(
        &mut self,
        src_pos: LocalPOS,
        dst: impl Into<VID>,
        e_id: impl Into<EID>,
    ) {
        let e_id = e_id.into();
        self.node_writer.add_outbound_edge_inner::<i64>(
            None,
            src_pos,
            dst,
            e_id.with_layer(STATIC_GRAPH_LAYER_ID),
            WriteMode::Bulk,
            |layer_id| {
                Self::update_layer_count(layer_id, &mut self.layers);
            },
        );
    }

    pub fn add_static_inbound_edge(
        &mut self,
        dst_pos: LocalPOS,
        src: impl Into<VID>,
        e_id: impl Into<EID>,
    ) {
        let e_id = e_id.into();
        self.node_writer.add_inbound_edge_inner::<i64>(
            None,
            dst_pos,
            src,
            e_id.with_layer(STATIC_GRAPH_LAYER_ID),
            WriteMode::Bulk,
            |layer_id| {
                Self::update_layer_count(layer_id, &mut self.layers);
            },
        );
    }

    #[inline(always)]
    pub fn add_outbound_edge<T: AsTime>(
        &mut self,
        t: Option<T>,
        src_pos: impl Into<LocalPOS>,
        dst: impl Into<VID>,
        e_id: impl Into<ELID>,
    ) {
        self.node_writer.add_outbound_edge_inner(
            t,
            src_pos,
            dst,
            e_id,
            WriteMode::Bulk,
            |layer_id| {
                Self::update_layer_count(layer_id, &mut self.layers);
            },
        );
    }

    pub fn add_inbound_edge<T: AsTime>(
        &mut self,
        t: Option<T>,
        dst_pos: impl Into<LocalPOS>,
        src: impl Into<VID>,
        e_id: impl Into<ELID>,
    ) {
        self.node_writer.add_inbound_edge_inner(
            t,
            dst_pos,
            src,
            e_id,
            WriteMode::Bulk,
            |layer_id| {
                Self::update_layer_count(layer_id, &mut self.layers);
            },
        );
    }

    fn update_layer_count(layer_id: LayerId, layers: &mut Vec<usize>) {
        if layers.len() <= layer_id.0 {
            layers.resize_with(layer_id.0 + 1, Default::default);
        }
        layers[layer_id.0] += 1;
    }

    #[inline(always)]
    pub fn update_timestamp<T: AsTime>(&mut self, t: T, pos: LocalPOS, e_id: ELID) {
        self.node_writer
            .update_timestamp_inner(t, pos, e_id, WriteMode::Bulk);
    }

    #[inline(always)]
    pub fn store_node_id(&mut self, pos: LocalPOS, gid: GID) {
        let gid = match gid {
            GID::U64(id) => Prop::U64(id),
            GID::Str(s) => Prop::str(s),
        };
        let props = [(NODE_ID_PROP_ID, gid)];
        self.node_writer
            .update_c_props_inner(pos, STATIC_GRAPH_LAYER_ID, props, |layer_id| {
                Self::update_layer_count(layer_id, &mut self.layers);
            });
    }
}

impl<'a, MP: DerefMut<Target = MemNodeSegment>, ES: NodeSegmentOps> Drop
    for BulkNodeWriter<'a, MP, ES>
{
    fn drop(&mut self) {
        for (layer_id, count) in self.layers.iter().enumerate() {
            self.node_writer
                .graph_stats
                .increment_by(LayerId(layer_id), *count);
        }
    }
}
