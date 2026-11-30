use crate::{
    LocalPOS, NodeDeletions, NodeEdgeAdditions, NodePropAdditions, NodeTProps,
    api::nodes::{NodeEntryOps, NodeRefOps},
    generic_t_props::WithTProps,
    generic_time_ops::{
        DeletionCellsRef, EdgeAdditionCellsRef, LayerIter, PropAdditionCellsRef, WithTimeCells,
    },
    segments::{additions::MemTimeCell, node::segment::MemNodeSegment},
};
use either::Either;
use itertools::Itertools;
use raphtory_api::core::{
    Direction,
    entities::{
        EID, LayerId, VID,
        properties::{
            meta::{Meta, STATIC_GRAPH_LAYER_ID},
            prop::Prop,
        },
    },
};
use raphtory_core::{
    entities::{LayerIds, edges::edge_ref::EdgeRef, properties::tprop::TPropCell},
    storage::timeindex::{EventTime, TimeIndexOps},
};
use std::{
    ops::{Deref, Range},
    sync::Arc,
};

pub struct MemNodeEntry<'a, MNS> {
    pos: LocalPOS,
    ns: MNS,
    __marker: std::marker::PhantomData<&'a ()>,
}

impl<'a, MNS: Deref<Target = MemNodeSegment>> MemNodeEntry<'a, MNS> {
    pub fn new(pos: LocalPOS, ns: MNS) -> Self {
        Self {
            pos,
            ns,
            __marker: std::marker::PhantomData,
        }
    }
}

impl<'a, MNS: Deref<Target = MemNodeSegment> + Send + Sync + 'a> NodeEntryOps
    for MemNodeEntry<'a, MNS>
{
    type Ref<'b>
        = MemNodeRef<'b>
    where
        'a: 'b,
        MNS: 'b;

    fn as_ref<'b>(&'b self) -> Self::Ref<'b> {
        MemNodeRef {
            pos: self.pos,
            ns: self.ns.deref(),
        }
    }
}

#[derive(Copy, Clone, Debug)]
pub struct MemNodeRef<'a> {
    pos: LocalPOS,
    ns: &'a MemNodeSegment,
}

impl<'a> MemNodeRef<'a> {
    pub fn new(pos: LocalPOS, ns: &'a MemNodeSegment) -> Self {
        Self { pos, ns }
    }
}

impl<'a> WithTimeCells<'a> for MemNodeRef<'a> {
    type TimeCell = MemTimeCell<'a>;

    fn t_props_tc(
        self,
        layer_id: LayerId,
        range: Option<(EventTime, EventTime)>,
    ) -> impl Iterator<Item = Self::TimeCell> + 'a {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .map(|seg| MemTimeCell::Props(seg.times_from_props(self.pos)))
            .into_iter()
            .map(move |t_cell| {
                range
                    .map(|(start, end)| t_cell.range(start..end))
                    .unwrap_or_else(|| t_cell)
            })
    }

    fn additions_tc(
        self,
        layer_id: LayerId,
        range: Option<(EventTime, EventTime)>,
    ) -> impl Iterator<Item = Self::TimeCell> + 'a {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .map(|seg| MemTimeCell::Edges(seg.additions(self.pos)))
            .into_iter()
            .map(move |t_cell| {
                range
                    .map(|(start, end)| t_cell.range(start..end))
                    .unwrap_or_else(|| t_cell)
            })
    }

    fn deletions_tc(
        self,
        layer_id: LayerId,
        range: Option<(EventTime, EventTime)>,
    ) -> impl Iterator<Item = Self::TimeCell> + 'a {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .map(|seg| MemTimeCell::Deletions(seg.deletions(self.pos)))
            .into_iter()
            .map(move |t_cell| {
                range
                    .map(|(start, end)| t_cell.range(start..end))
                    .unwrap_or_else(|| t_cell)
            })
    }

    fn num_layers(&self) -> usize {
        self.ns.as_ref().len()
    }
}

impl<'a> WithTProps<'a> for MemNodeRef<'a> {
    type TProp = TPropCell<'a>;

    fn num_layers(&self) -> usize {
        self.ns.as_ref().len()
    }

    fn into_t_props(
        self,
        layer_id: LayerId,
        prop_id: usize,
    ) -> impl Iterator<Item = Self::TProp> + 'a {
        let node_pos = self.pos;
        self.ns
            .as_ref()
            .get(layer_id.0)
            .and_then(|layer| layer.t_prop(node_pos, prop_id))
            .into_iter()
    }
}

impl<'a> NodeRefOps<'a> for MemNodeRef<'a> {
    type Additions = NodePropAdditions<'a>;
    type EdgeAdditions = NodeEdgeAdditions<'a>;

    type Deletions = NodeDeletions<'a>;
    type TProps = NodeTProps<'a>;

    fn node_meta(self) -> &'a Arc<Meta> {
        self.ns.node_meta()
    }

    fn vid(&self) -> VID {
        self.ns.to_vid(self.pos)
    }

    fn out_edges(self, layer_id: LayerId) -> impl Iterator<Item = (VID, EID)> + 'a {
        self.ns.out_edges(self.pos, layer_id)
    }

    fn inb_edges(self, layer_id: LayerId) -> impl Iterator<Item = (VID, EID)> + 'a {
        self.ns.inb_edges(self.pos, layer_id)
    }

    fn out_edges_sorted(self, layer_id: LayerId) -> impl Iterator<Item = (VID, EID)> + 'a {
        self.ns.out_edges(self.pos, layer_id)
    }

    fn inb_edges_sorted(self, layer_id: LayerId) -> impl Iterator<Item = (VID, EID)> + 'a {
        self.ns.inb_edges(self.pos, layer_id)
    }

    fn c_prop(self, layer_id: LayerId, prop_id: usize) -> Option<Prop> {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .and_then(|layer| layer.c_prop(self.pos, prop_id))
    }

    fn c_prop_str(self, layer_id: LayerId, prop_id: usize) -> Option<&'a str> {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .and_then(|layer| layer.c_prop_str(self.pos, prop_id))
    }

    fn node_additions<L: Into<LayerIter<'a>>>(self, layer_id: L) -> Self::Additions {
        NodePropAdditions::new_with_layer(PropAdditionCellsRef::new(self), layer_id)
    }

    fn edge_additions<L: Into<LayerIter<'a>>>(self, layer_id: L) -> Self::EdgeAdditions {
        NodeEdgeAdditions::new_with_layer(EdgeAdditionCellsRef::new(self), layer_id)
    }

    fn node_deletions<L: Into<LayerIter<'a>>>(self, layer_id: L) -> Self::Deletions {
        NodeDeletions::new_with_layer(DeletionCellsRef::new(self), layer_id)
    }

    fn degree(self, layers: &LayerIds, dir: Direction) -> usize {
        match layers {
            LayerIds::One(layer_id) => self.ns.degree(self.pos, *layer_id, dir),
            LayerIds::All => self.ns.degree(self.pos, STATIC_GRAPH_LAYER_ID, dir),
            LayerIds::None => 0,
            LayerIds::Multiple(ids) => {
                if ids.contains(STATIC_GRAPH_LAYER_ID) {
                    // static graph is a superset of all layers
                    self.ns.degree(self.pos, STATIC_GRAPH_LAYER_ID, dir)
                } else {
                    match dir {
                        Direction::OUT => ids
                            .iter()
                            .map(|id| self.out_nbrs_sorted(id))
                            .kmerge()
                            .dedup()
                            .count(),
                        Direction::IN => ids
                            .iter()
                            .map(|id| self.inb_nbrs_sorted(id))
                            .kmerge()
                            .dedup()
                            .count(),
                        Direction::BOTH => ids
                            .iter()
                            .map(|id| {
                                self.out_nbrs_sorted(id)
                                    .merge(self.inb_nbrs_sorted(id))
                                    .dedup()
                            })
                            .kmerge()
                            .dedup()
                            .count(),
                    }
                }
            }
        }
    }

    fn find_edge(&self, dst: VID, layers: &LayerIds) -> Option<EdgeRef> {
        let eid = match layers {
            LayerIds::One(layer_id) => self.ns.get_out_edge(self.pos, dst, *layer_id),
            LayerIds::All => self.ns.get_out_edge(self.pos, dst, STATIC_GRAPH_LAYER_ID),
            LayerIds::Multiple(layers) => layers
                .iter()
                .find_map(|layer_id| self.ns.get_out_edge(self.pos, dst, layer_id)),
            LayerIds::None => None,
        };

        let src_id = self.ns.to_vid(self.pos);
        eid.map(|eid| EdgeRef::new_outgoing(eid, src_id, dst))
    }

    fn t_prop<L: Into<LayerIter<'a>>>(self, layer_ids: L, prop_id: usize) -> Self::TProps {
        NodeTProps::new(self, layer_ids.into(), prop_id)
    }

    fn num_layers(&self) -> usize {
        self.ns.as_ref().len()
    }

    fn has_layer(self, layer_id: LayerId) -> bool {
        self.ns
            .as_ref()
            .get(layer_id.0)
            .is_some_and(|layer| layer.has_item(self.pos))
    }

    fn temp_prop_rows(
        self,
        w: Option<Range<EventTime>>,
        prop_ids: &'a [usize],
        layer_id: LayerId,
    ) -> impl Iterator<Item = (EventTime, Vec<(usize, Prop)>)> + 'a {
        let t_prop_log = self
            .ns
            .get_layer(layer_id)
            .map(|layer| (layer.t_prop_rows(self.pos), layer.properties()));
        t_prop_log
            .into_iter()
            .flat_map(move |(t_cell, properties)| {
                let t_iter = match w.clone() {
                    Some(w) => Either::Left(t_cell.iter_window(w)),
                    None => Either::Right(t_cell.iter()),
                };
                t_iter.map(move |(t, row)| {
                    let props: Vec<_> = (*row)
                        .into_iter()
                        .flat_map(|row| {
                            prop_ids.iter().filter_map(move |id| {
                                properties
                                    .t_column(*id)
                                    .and_then(|col| col.get(row).map(|v| (*id, v)))
                            })
                        })
                        .collect();
                    (*t, props)
                })
            })
    }
}
