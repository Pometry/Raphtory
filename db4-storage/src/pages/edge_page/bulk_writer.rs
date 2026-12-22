use crate::{
    LocalPOS, api::edges::EdgeSegmentOps, pages::edge_page::writer::EdgeWriter,
    properties::WriteMode, segments::edge::segment::MemEdgeSegment,
};
use raphtory_api::core::entities::{
    EID, LayerId, VID,
    properties::{meta::STATIC_GRAPH_LAYER_ID, prop::AsPropRef},
};
use raphtory_core::storage::timeindex::{AsTime, EventTime};
use std::ops::DerefMut;

pub struct BulkEdgeWriter<
    'a,
    MP: DerefMut<Target = MemEdgeSegment> + std::fmt::Debug,
    ES: EdgeSegmentOps,
> {
    edge_writer: EdgeWriter<'a, MP, ES>,
    layers: Vec<usize>,
    earliest: EventTime,
    latest: EventTime,
}

impl<'a, MP: DerefMut<Target = MemEdgeSegment> + std::fmt::Debug, ES: EdgeSegmentOps>
    From<EdgeWriter<'a, MP, ES>> for BulkEdgeWriter<'a, MP, ES>
{
    fn from(value: EdgeWriter<'a, MP, ES>) -> Self {
        Self {
            edge_writer: value,
            layers: vec![0],
            earliest: EventTime::MAX,
            latest: EventTime::MIN,
        }
    }
}

impl<'a, MP: DerefMut<Target = MemEdgeSegment> + std::fmt::Debug, ES: EdgeSegmentOps>
    BulkEdgeWriter<'a, MP, ES>
{
    #[allow(clippy::too_many_arguments)]
    pub fn bulk_add_edge<P: AsPropRef>(
        &mut self,
        t: EventTime,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        edge_exists: bool,
        layer_id: LayerId,
        c_props: impl IntoIterator<Item = (usize, P)>,
        t_props: impl IntoIterator<Item = (usize, P)>,
    ) {
        if !edge_exists
            && self.edge_writer.head.insert_static_edge_internal(
                edge_pos,
                src,
                dst,
                STATIC_GRAPH_LAYER_ID,
            )
        {
            self.increment_layer_num_edges(STATIC_GRAPH_LAYER_ID);
        }

        if self.edge_writer.head.insert_edge_with(
            t,
            edge_pos,
            src,
            dst,
            layer_id,
            t_props,
            WriteMode::Bulk,
        ) && !self.edge_writer.segment.immut_has_edge(edge_pos, layer_id)
        {
            self.increment_layer_num_edges(layer_id);
        }

        self.update_time(t);

        self.edge_writer
            .head
            .update_const_properties(edge_pos, src, dst, layer_id, c_props);
    }

    pub fn bulk_delete_edge(
        &mut self,
        t: EventTime,
        edge_pos: LocalPOS,
        src: VID,
        dst: VID,
        exists: bool,
        layer_id: LayerId,
    ) {
        if !exists
            && self.edge_writer.head.insert_static_edge_internal(
                edge_pos,
                src,
                dst,
                STATIC_GRAPH_LAYER_ID,
            )
        {
            self.increment_layer_num_edges(STATIC_GRAPH_LAYER_ID);
        }

        self.update_time(t);
        if self
            .edge_writer
            .head
            .delete_edge_with(t, edge_pos, src, dst, layer_id, WriteMode::Bulk)
            && !self.edge_writer.segment.immut_has_edge(edge_pos, layer_id)
        {
            self.increment_layer_num_edges(layer_id);
        }
    }

    #[inline]
    fn increment_layer_num_edges(&mut self, layer_id: LayerId) {
        if self.layers.len() <= layer_id.0 {
            self.layers.resize_with(layer_id.0 + 1, Default::default);
        }
        self.layers[layer_id.0] += 1;
    }

    #[inline]
    fn update_time(&mut self, t: EventTime) {
        self.earliest = self.earliest.min(t);
        self.latest = self.latest.max(t);
    }

    #[inline(always)]
    pub fn resolve_pos(&self, edge_id: EID) -> Option<LocalPOS> {
        self.edge_writer.resolve_pos(edge_id)
    }
}

impl<'a, MP: DerefMut<Target = MemEdgeSegment> + std::fmt::Debug, ES: EdgeSegmentOps> Drop
    for BulkEdgeWriter<'a, MP, ES>
{
    fn drop(&mut self) {
        for (layer_id, count) in self.layers.iter().enumerate() {
            self.edge_writer
                .graph_stats
                .increment_by(LayerId(layer_id), *count);
        }
        self.edge_writer.graph_stats.update_time(self.earliest.t());
        self.edge_writer.graph_stats.update_time(self.latest.t());
    }
}
