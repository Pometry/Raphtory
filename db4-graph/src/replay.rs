//! Replays one logged write under the locks of the segments it touches.
//! The caller must be the only writer of the graph while it replays.

use crate::TemporalGraph;
use raphtory_api::core::{
    entities::{
        edges::edge_ref::Dir,
        properties::{
            meta::{Meta, DEFAULT_NODE_TYPE_ID, STATIC_GRAPH_LAYER_ID},
            prop::Prop,
        },
        LayerId, EID, GID, VID,
    },
    storage::timeindex::EventTime,
};
use std::iter;
use storage::{
    api::{
        edges::EdgeSegmentOps, graph_props::GraphPropSegmentOps, node_type_index::NodeTypeIndexOps,
        nodes::NodeSegmentOps,
    },
    error::StorageError,
    pages::node_type_index::writer::NodeTypeIndexWriter,
    persist::strategy::PersistenceStrategy,
    resolver::GIDResolverOps,
    segments::graph_prop::segment::MemGraphPropSegment,
    wal::{GraphReplay, TransactionID, LSN},
    ES, GS, NS,
};

impl<EXT> GraphReplay for &TemporalGraph<EXT>
where
    EXT: PersistenceStrategy<NS = NS<EXT>, ES = ES<EXT>, GS = GS<EXT>>,
    NS<EXT>: NodeSegmentOps<Extension = EXT>,
    ES<EXT>: EdgeSegmentOps<Extension = EXT>,
    GS<EXT>: GraphPropSegmentOps<Extension = EXT>,
{
    fn replay_add_edge(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        t: EventTime,
        mut src_name: Option<GID>,
        src_id: VID,
        mut dst_name: Option<GID>,
        dst_id: VID,
        eid: EID,
        props: Vec<(String, usize, Prop)>,
        layer_name: Option<String>,
        layer_id: LayerId,
    ) -> Result<(), StorageError> {
        // Later writes must not reuse an event id that came from the log.
        self.storage().set_max_event_id(t.1.saturating_add(1));

        // Insert node ids into resolver.
        if let Some(src_name) = src_name.as_ref() {
            self.gid_resolver.set(src_name.as_ref(), src_id)?;
        }

        if let Some(dst_name) = dst_name.as_ref() {
            self.gid_resolver.set(dst_name.as_ref(), dst_id)?;
        }

        // Insert layer id into the layer meta of both edge and node.
        self.edge_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);
        self.node_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);

        // One writer per node segment: a flush between the endpoint writes would mark the
        // segment as holding this entry and skip the second write.
        let nodes = self.storage().nodes();
        let (src_segment_id, src_pos) = nodes.resolve_pos(src_id);
        let (dst_segment_id, dst_pos) = nodes.resolve_pos(dst_id);
        drop(nodes.grow_locked(src_segment_id.max(dst_segment_id) + 1)); // Create enough segments.

        let edges = self.storage().edges();
        let (edge_segment_id, edge_pos) = edges.resolve_pos(eid);
        drop(edges.grow(edge_segment_id + 1));

        // Replay the edge only if it doesn't exist in immut.
        let replay_edge = edges.wait_for_segment(edge_segment_id).immut_lsn() < lsn;
        if replay_edge {
            let edge_meta = self.edge_meta();

            // Insert prop ids into edge meta.
            unify_types(edge_meta, &props, true)?;
            // Presence is marked before the segment locks are taken, so a wait for a reader holds no segment.
            edge_meta
                .temporal_prop_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));
        }

        // Node segments in ascending id, then the edge segment, as a live write takes them.
        let low = src_segment_id.min(dst_segment_id);
        let high = (dst_segment_id != src_segment_id).then_some(src_segment_id.max(dst_segment_id));
        let segment_ids: Vec<_> = iter::once(low)
            .chain(high)
            // Replay this entry only if it doesn't exist in immut.
            .filter(|&segment_id| nodes.wait_for_segment(segment_id).immut_lsn() < lsn)
            .collect();
        // Never wait for a node segment while holding another: a reader may hold it and want ours.
        let mut node_writers = loop {
            let mut ids = segment_ids.iter().copied();
            let mut writers: Vec<_> = ids
                .next()
                .map(|id| (id, nodes.writer(id)))
                .into_iter()
                .collect();
            writers.extend(ids.map_while(|id| Some((id, nodes.try_writer(id)?))));
            if writers.len() == segment_ids.len() {
                break writers;
            }
        };
        let mut edge_writer = replay_edge.then(|| edges.get_writer(eid));

        for (segment_id, writer) in &mut node_writers {
            let segment_id = *segment_id;

            if segment_id == src_segment_id {
                // Increment the node counter for this segment if this is a new node.
                if !writer.has_node(src_pos, STATIC_GRAPH_LAYER_ID) {
                    writer.increment_seg_num_nodes();
                }

                if let Some(name) = src_name.take() {
                    writer.store_node_id(src_pos, name);
                }

                let is_new_edge_in_static = writer
                    .get_out_edge(src_pos, dst_id, STATIC_GRAPH_LAYER_ID)
                    .is_none();
                let is_new_edge_in_layer = writer.get_out_edge(src_pos, dst_id, layer_id).is_none();

                // Add the edge to the static graph if it doesn't already exist.
                if is_new_edge_in_static {
                    writer.add_static_outbound_edge(src_pos, dst_id, eid);
                }

                // Add the edge to the layer if it doesn't already exist, else just record the timestamp.
                if is_new_edge_in_layer {
                    writer.add_outbound_edge(
                        Some(t),
                        src_pos,
                        dst_id,
                        eid.into_layer_addition(layer_id, Dir::Out),
                    );
                } else {
                    writer.update_timestamp(
                        t,
                        src_pos,
                        eid.into_layer_addition(layer_id, Dir::Out),
                    );
                }
            }

            if segment_id == dst_segment_id {
                // Increment the node counter for this segment if this is a new node.
                if !writer.has_node(dst_pos, STATIC_GRAPH_LAYER_ID) {
                    writer.increment_seg_num_nodes();
                }

                if let Some(name) = dst_name.take() {
                    writer.store_node_id(dst_pos, name);
                }

                let is_new_edge_in_static = writer
                    .get_inb_edge(dst_pos, src_id, STATIC_GRAPH_LAYER_ID)
                    .is_none();
                let is_new_edge_in_layer = writer.get_inb_edge(dst_pos, src_id, layer_id).is_none();

                // Add the edge to the static graph if it doesn't already exist.
                if is_new_edge_in_static {
                    writer.add_static_inbound_edge(dst_pos, src_id, eid);
                }

                // Add the edge to the layer if it doesn't already exist, else just record the timestamp.
                if is_new_edge_in_layer {
                    writer.add_inbound_edge(
                        Some(t),
                        dst_pos,
                        src_id,
                        eid.into_layer_addition(layer_id, Dir::Into),
                    );
                } else {
                    writer.update_timestamp(
                        t,
                        dst_pos,
                        eid.into_layer_addition(layer_id, Dir::Into),
                    );
                }
            }

            writer.set_lsn(lsn);
        }

        // Add temporal props to the edge.
        if let Some(edge_writer) = edge_writer.as_mut() {
            let is_new_edge_in_static = edge_writer
                .get_edge(STATIC_GRAPH_LAYER_ID, edge_pos)
                .is_none();

            // Add edge into the static graph if it doesn't already exist.
            if is_new_edge_in_static {
                let already_counted = false;
                edge_writer.add_static_edge(Some(edge_pos), src_id, dst_id, already_counted);
            }

            // Add edge into the specified layer with timestamp and props.
            edge_writer.add_edge(
                t,
                edge_pos,
                src_id,
                dst_id,
                props
                    .into_iter()
                    .map(|(_, prop_id, prop_value)| (prop_id, prop_value)),
                layer_id,
            );

            edge_writer.set_lsn(lsn);
        }

        // The edge goes last, so a reader that finds the edge in a node also finds its row.
        drop(node_writers);
        Ok(())
    }

    fn replay_add_edge_metadata(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        eid: EID,
        layer_id: LayerId,
        props: Vec<(String, usize, Prop)>,
    ) -> Result<(), StorageError> {
        let edges = self.storage().edges();
        let (edge_segment_id, edge_pos) = edges.resolve_pos(eid);
        drop(edges.grow(edge_segment_id + 1));

        let immut_lsn = edges.wait_for_segment(edge_segment_id).immut_lsn();

        if immut_lsn < lsn {
            let edge_meta = self.edge_meta();

            unify_types(edge_meta, &props, false)?;
            // Presence is marked before the segment locks are taken, so a wait for a reader holds no segment.
            edge_meta
                .metadata_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));

            let mut edge_writer = edges.get_writer(eid);

            let (src, dst) = edge_writer.get_edge(layer_id, edge_pos).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Edge {eid:?} not found in layer {layer_id} during replay_add_edge_metadata"
                ))
            })?;

            let props = props.into_iter().map(|(_, id, p)| (id, p));

            // No need to check metadata since the operation was logged after validation.
            edge_writer.update_c_props(edge_pos, src, dst, layer_id, props);
            edge_writer.set_lsn(lsn);
        }

        Ok(())
    }

    fn replay_delete_edge(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        t: EventTime,
        mut src_name: Option<GID>,
        src_id: VID,
        mut dst_name: Option<GID>,
        dst_id: VID,
        eid: EID,
        layer_name: Option<String>,
        layer_id: LayerId,
    ) -> Result<(), StorageError> {
        // Later writes must not reuse an event id that came from the log.
        self.storage().set_max_event_id(t.1.saturating_add(1));

        // Insert node ids into resolver.
        if let Some(src_name) = src_name.as_ref() {
            self.gid_resolver.set(src_name.as_ref(), src_id)?;
        }

        if let Some(dst_name) = dst_name.as_ref() {
            self.gid_resolver.set(dst_name.as_ref(), dst_id)?;
        }

        // Insert layer id into the layer meta of both edge and node.
        self.edge_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);
        self.node_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);

        let nodes = self.storage().nodes();
        let (src_segment_id, src_pos) = nodes.resolve_pos(src_id);
        let (dst_segment_id, dst_pos) = nodes.resolve_pos(dst_id);
        drop(nodes.grow_locked(src_segment_id.max(dst_segment_id) + 1)); // Create enough segments.

        let edges = self.storage().edges();
        let (edge_segment_id, edge_pos) = edges.resolve_pos(eid);
        drop(edges.grow(edge_segment_id + 1));

        // Replay the edge only if it doesn't exist in immut.
        let replay_edge = edges.wait_for_segment(edge_segment_id).immut_lsn() < lsn;

        // Node segments in ascending id, then the edge segment, as a live write takes them.
        let low = src_segment_id.min(dst_segment_id);
        let high = (dst_segment_id != src_segment_id).then_some(src_segment_id.max(dst_segment_id));
        let segment_ids: Vec<_> = iter::once(low)
            .chain(high)
            // Replay this entry only if it doesn't exist in immut.
            .filter(|&segment_id| nodes.wait_for_segment(segment_id).immut_lsn() < lsn)
            .collect();
        // Never wait for a node segment while holding another: a reader may hold it and want ours.
        let mut node_writers = loop {
            let mut ids = segment_ids.iter().copied();
            let mut writers: Vec<_> = ids
                .next()
                .map(|id| (id, nodes.writer(id)))
                .into_iter()
                .collect();
            writers.extend(ids.map_while(|id| Some((id, nodes.try_writer(id)?))));
            if writers.len() == segment_ids.len() {
                break writers;
            }
        };
        let mut edge_writer = replay_edge.then(|| edges.get_writer(eid));

        for (segment_id, writer) in &mut node_writers {
            let segment_id = *segment_id;

            if segment_id == src_segment_id {
                let elid = eid.into_layer_deletion(layer_id, Dir::Out);
                // Increment the node counter for this segment if this is a new node.
                if !writer.has_node(src_pos, STATIC_GRAPH_LAYER_ID) {
                    writer.increment_seg_num_nodes();
                }

                if let Some(name) = src_name.take() {
                    writer.store_node_id(src_pos, name);
                }

                let is_new_edge_in_static = writer
                    .get_out_edge(src_pos, dst_id, STATIC_GRAPH_LAYER_ID)
                    .is_none();
                let is_new_edge_in_layer = writer.get_out_edge(src_pos, dst_id, layer_id).is_none();

                // Add the edge to the static graph if it doesn't already exist.
                if is_new_edge_in_static {
                    writer.add_static_outbound_edge(src_pos, dst_id, eid);
                }

                // Add the edge to the layer if it doesn't already exist.
                if is_new_edge_in_layer {
                    writer.add_outbound_edge(Some(t), src_pos, dst_id, elid);
                }

                // Always record the deletion time.
                writer.update_deletion_time(t, src_pos, elid);
            }

            // If the src and dst are in the same segment, apply the write immediately
            // using the same writer and set the LSN.
            if segment_id == dst_segment_id {
                let elid = eid.into_layer_deletion(layer_id, Dir::Into);
                // Increment the node counter for this segment if this is a new node.
                if !writer.has_node(dst_pos, STATIC_GRAPH_LAYER_ID) {
                    writer.increment_seg_num_nodes();
                }

                if let Some(name) = dst_name.take() {
                    writer.store_node_id(dst_pos, name);
                }

                let is_new_edge_in_static = writer
                    .get_inb_edge(dst_pos, src_id, STATIC_GRAPH_LAYER_ID)
                    .is_none();
                let is_new_edge_in_layer = writer.get_inb_edge(dst_pos, src_id, layer_id).is_none();

                // Add the edge to the static graph if it doesn't already exist.
                if is_new_edge_in_static {
                    writer.add_static_inbound_edge(dst_pos, src_id, eid);
                }

                // Add the edge to the layer if it doesn't already exist.
                if is_new_edge_in_layer {
                    writer.add_inbound_edge(Some(t), dst_pos, src_id, elid);
                }

                // Always record the deletion time.
                writer.update_deletion_time(t, dst_pos, elid);
            }

            writer.set_lsn(lsn);
        }

        // Delete the edge at (t, layer_id).
        if let Some(edge_writer) = edge_writer.as_mut() {
            let is_new_edge_in_static = edge_writer
                .get_edge(STATIC_GRAPH_LAYER_ID, edge_pos)
                .is_none();

            // Add the edge to the static graph if it doesn't already exist.
            if is_new_edge_in_static {
                let already_counted = false;
                edge_writer.add_static_edge(Some(edge_pos), src_id, dst_id, already_counted);
            }

            // Delete the edge from the layer at the specified timestamp.
            edge_writer.delete_edge(t, edge_pos, src_id, dst_id, layer_id);

            edge_writer.set_lsn(lsn);
        }

        // The edge goes last, so a reader that finds the edge in a node also finds its row.
        drop(node_writers);
        Ok(())
    }

    fn replay_add_node(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        t: EventTime,
        node_name: Option<GID>,
        node_id: VID,
        node_type_and_id: Option<(String, usize)>,
        props: Vec<(String, usize, Prop)>,
        layer_name: Option<String>,
        layer_id: LayerId,
    ) -> Result<(), StorageError> {
        // Later writes must not reuse an event id that came from the log.
        self.storage().set_max_event_id(t.1.saturating_add(1));

        // Insert node id into resolver.
        if let Some(ref name) = node_name {
            self.gid_resolver.set(name.as_ref(), node_id)?;
        }

        // Make layer name -> id mapping available to both edge and node meta.
        if let Some(name) = layer_name.as_deref() {
            self.edge_meta().layer_meta().set_id(name, layer_id.0);

            self.node_meta().layer_meta().set_id(name, layer_id.0);
        }

        // Resolve segment and check LSN.
        let nodes = self.storage().nodes();
        let (segment_id, pos) = nodes.resolve_pos(node_id);
        drop(nodes.grow_locked(segment_id + 1));

        let node_immut_lsn = nodes.wait_for_segment(segment_id).immut_lsn();
        let type_index = self.storage().node_type_index();

        // The type index goes before the node segment, as a live write takes them.
        if type_index.immut_lsn() < lsn {
            if let Some((_, node_type_id)) = node_type_and_id {
                if node_type_id != DEFAULT_NODE_TYPE_ID {
                    let mut index_writer = NodeTypeIndexWriter::new_shared(type_index.as_ref())?;
                    index_writer.insert(node_type_id, node_id);
                    index_writer.set_lsn(lsn);
                }
            }
        }

        // Replay this entry only if it doesn't exist in immut.
        if node_immut_lsn < lsn {
            let node_meta = self.node_meta();

            unify_types(node_meta, &props, true)?;

            // Presence is marked before the segment locks are taken, so a wait for a reader holds no segment.
            node_meta
                .temporal_prop_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));

            // Set node type metadata early to prevent issues with borrowing node_writer.
            if let Some((ref node_type, node_type_id)) = node_type_and_id {
                node_meta
                    .node_type_meta()
                    .set_id(node_type.as_str(), node_type_id);
            }

            let mut node_writer = nodes.writer(segment_id);

            if !node_writer.has_node(pos, STATIC_GRAPH_LAYER_ID) {
                node_writer.increment_seg_num_nodes();
            }

            if let Some(name) = node_name {
                node_writer.store_node_id(pos, name);
            }

            if let Some((_, node_type_id)) = node_type_and_id {
                node_writer.store_node_type(pos, node_type_id);
            }

            // Add the node with its timestamp and props to the specified layer.
            node_writer.add_props(
                t,
                pos,
                layer_id,
                props
                    .into_iter()
                    .map(|(_, prop_id, prop_value)| (prop_id, prop_value)),
            );

            node_writer.set_lsn(lsn);
        }

        Ok(())
    }

    fn replay_add_node_metadata(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        vid: VID,
        props: Vec<(String, usize, Prop)>,
    ) -> Result<(), StorageError> {
        let nodes = self.storage().nodes();
        let (segment_id, pos) = nodes.resolve_pos(vid);
        drop(nodes.grow_locked(segment_id + 1));

        let immut_lsn = nodes.wait_for_segment(segment_id).immut_lsn();

        if immut_lsn < lsn {
            let node_meta = self.node_meta();

            unify_types(node_meta, &props, false)?;

            // Presence is marked before the segment locks are taken, so a wait for a reader holds no segment.
            node_meta
                .metadata_mapper()
                .mark_props_in_layer(STATIC_GRAPH_LAYER_ID, props.iter().map(|(_, id, _)| *id));

            let mut node_writer = nodes.writer(segment_id);
            let props = props.into_iter().map(|(_, id, p)| (id, p));

            // No need to check metadata since the operation was logged after validation.
            node_writer.update_c_props(pos, STATIC_GRAPH_LAYER_ID, props);
            node_writer.set_lsn(lsn);
        }

        Ok(())
    }

    fn replay_set_node_type(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        vid: VID,
        node_type: String,
        node_type_id: usize,
    ) -> Result<(), StorageError> {
        let nodes = self.storage().nodes();
        let (segment_id, pos) = nodes.resolve_pos(vid);
        drop(nodes.grow_locked(segment_id + 1));

        let node_immut_lsn = nodes.wait_for_segment(segment_id).immut_lsn();
        let type_index = self.storage().node_type_index();

        // The type index goes before the node segment, as a live write takes them.
        if type_index.immut_lsn() < lsn && node_type_id != DEFAULT_NODE_TYPE_ID {
            let mut index_writer = NodeTypeIndexWriter::new_shared(type_index.as_ref())?;
            index_writer.insert(node_type_id, vid);
            index_writer.set_lsn(lsn);
        }

        if node_immut_lsn < lsn {
            let node_meta = self.node_meta();

            node_meta
                .node_type_meta()
                .set_id(node_type.as_str(), node_type_id);

            let mut node_writer = nodes.writer(segment_id);
            node_writer.store_node_type(pos, node_type_id);
            node_writer.set_lsn(lsn);
        }

        Ok(())
    }

    fn replay_add_graph_props(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        t: EventTime,
        props: Vec<(String, usize, Prop)>,
    ) -> Result<(), StorageError> {
        // Later writes must not reuse an event id that came from the log.
        self.storage().set_max_event_id(t.1.saturating_add(1));

        let segment = self.storage().graph_props().segment();
        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let graph_props_meta = self.graph_props_meta();

            unify_types(graph_props_meta, &props, true)?;
            // Presence is marked before the segment lock is taken, so a wait for a reader holds no segment.
            graph_props_meta.temporal_prop_mapper().mark_props_in_layer(
                MemGraphPropSegment::DEFAULT_LAYER,
                props.iter().map(|(_, id, _)| *id),
            );

            let props = props.into_iter().map(|(_, id, prop)| (id, prop));
            let mut graph_props = self.storage().graph_props().write_locked();

            graph_props.add_properties(t, props);
            graph_props.set_lsn(lsn);
        }

        Ok(())
    }

    fn replay_add_graph_metadata(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        props: Vec<(String, usize, Prop)>,
    ) -> Result<(), StorageError> {
        let segment = self.storage().graph_props().segment();
        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let graph_props_meta = self.graph_props_meta();

            unify_types(graph_props_meta, &props, false)?;
            // Presence is marked before the segment lock is taken, so a wait for a reader holds no segment.
            graph_props_meta.metadata_mapper().mark_props_in_layer(
                MemGraphPropSegment::DEFAULT_LAYER,
                props.iter().map(|(_, id, _)| *id),
            );

            let props = props.into_iter().map(|(_, id, prop)| (id, prop));
            let mut graph_props = self.storage().graph_props().write_locked();

            graph_props.update_metadata(props);
            graph_props.set_lsn(lsn);
        }

        Ok(())
    }
}

fn unify_types(
    meta: &Meta,
    props: &[(String, usize, Prop)],
    temporal: bool,
) -> Result<(), StorageError> {
    let prop_mapper = if !temporal {
        meta.metadata_mapper()
    } else {
        meta.temporal_prop_mapper()
    };
    let mut write_locked_mapper = prop_mapper.write_locked_mappers();
    for (prop_name, prop_id, prop_value) in props {
        write_locked_mapper.set_or_unify_id_and_dtype(
            prop_name.as_ref(),
            *prop_id,
            prop_value.dtype(),
        )?;
    }
    Ok(())
}
