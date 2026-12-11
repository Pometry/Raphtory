//! Implements WAL replay for a `WriteLockedGraph`.
//! Allows for fast replay by making use of one-time lock acquisition for
//! all the segments in the graph.

use crate::WriteLockedGraph;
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
    api::{edges::EdgeSegmentOps, graph_props::GraphPropSegmentOps, nodes::NodeSegmentOps},
    error::StorageError,
    persist::strategy::PersistenceStrategy,
    resolver::GIDResolverOps,
    segments::graph_prop::segment::MemGraphPropSegment,
    wal::{GraphReplay, TransactionID, LSN},
    ES, GS, NS,
};

impl<EXT> GraphReplay for WriteLockedGraph<'_, EXT>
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
        // Insert node ids into resolver.
        if let Some(src_name) = src_name.as_ref() {
            self.graph().gid_resolver.set(src_name.as_ref(), src_id)?;
        }

        if let Some(dst_name) = dst_name.as_ref() {
            self.graph().gid_resolver.set(dst_name.as_ref(), dst_id)?;
        }

        // Insert layer id into the layer meta of both edge and node.
        self.graph()
            .edge_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);
        self.graph()
            .node_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);

        // One writer per node segment: a flush between the endpoint writes would mark the
        // segment as holding this entry and skip the second write.
        let (src_segment_id, src_pos) = self.graph().storage().nodes().resolve_pos(src_id);
        let (dst_segment_id, dst_pos) = self.graph().storage().nodes().resolve_pos(dst_id);
        self.resize_segments_to_vid(src_id); // Create enough segments.
        self.resize_segments_to_vid(dst_id);

        let dst_segment = (dst_segment_id != src_segment_id).then_some(dst_segment_id);

        for segment_id in iter::once(src_segment_id).chain(dst_segment) {
            let segment = self.graph().storage().nodes().wait_for_segment(segment_id);

            // Replay this entry only if it doesn't exist in immut.
            if segment.immut_lsn() >= lsn {
                continue;
            }

            let writer = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_add_edge"
                ))
            })?;

            let mut writer = writer.writer();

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

        // Grab edge writer and add temporal props.
        let (edge_segment_id, edge_pos) = self.graph().storage().edges().resolve_pos(eid);
        self.resize_segments_to_eid(eid);

        let segment = self
            .graph()
            .storage()
            .edges()
            .wait_for_segment(edge_segment_id);

        let immut_lsn = segment.immut_lsn();

        // Replay this entry only if it doesn't exist in immut.
        if immut_lsn < lsn {
            let edge_meta = self.graph().edge_meta();

            // Insert prop ids into edge meta.
            unify_types(edge_meta, &props, true)?;
            edge_meta
                .temporal_prop_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));

            let edge_writer = self.edges.get_mut(edge_segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Edge segment {edge_segment_id} not found during replay_add_edge"
                ))
            })?;

            let mut edge_writer = edge_writer.writer();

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
        let (edge_segment_id, edge_pos) = self.graph().storage().edges().resolve_pos(eid);
        self.resize_segments_to_eid(eid);

        let segment = self
            .graph()
            .storage()
            .edges()
            .wait_for_segment(edge_segment_id);

        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let edge_meta = self.graph().edge_meta();

            unify_types(edge_meta, &props, false)?;
            // Replay marks presence while holding segment locks. This is only safe because it runs
            // before any locked graph exists.
            edge_meta
                .metadata_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));

            let edge_writer = self.edges.get_mut(edge_segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Edge segment {edge_segment_id} not found during replay_add_edge_metadata"
                ))
            })?;

            let mut edge_writer = edge_writer.writer();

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
        // Insert node ids into resolver.
        if let Some(src_name) = src_name.as_ref() {
            self.graph().gid_resolver.set(src_name.as_ref(), src_id)?;
        }

        if let Some(dst_name) = dst_name.as_ref() {
            self.graph().gid_resolver.set(dst_name.as_ref(), dst_id)?;
        }

        // Insert layer id into the layer meta of both edge and node.
        self.graph()
            .edge_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);
        self.graph()
            .node_meta()
            .layer_meta()
            .set_id(layer_name.as_deref().unwrap_or("_default"), layer_id.0);

        let (src_segment_id, src_pos) = self.graph().storage().nodes().resolve_pos(src_id);
        let (dst_segment_id, dst_pos) = self.graph().storage().nodes().resolve_pos(dst_id);
        self.resize_segments_to_vid(src_id); // Create enough segments.
        self.resize_segments_to_vid(dst_id);

        let dst_segment = (dst_segment_id != src_segment_id).then_some(dst_segment_id);

        for segment_id in iter::once(src_segment_id).chain(dst_segment) {
            let segment = self.graph().storage().nodes().wait_for_segment(segment_id);

            // Replay this entry only if it doesn't exist in immut.
            if segment.immut_lsn() >= lsn {
                continue;
            }

            let writer = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_delete_edge"
                ))
            })?;

            let mut writer = writer.writer();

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
            // using the same writer and set the LSN. The `dst_segment` iteration will
            // be skipped on the LSN check.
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

        // Grab edge writer and delete the edge at (t, layer_id).
        let (edge_segment_id, edge_pos) = self.graph().storage().edges().resolve_pos(eid);
        self.resize_segments_to_eid(eid);

        let segment = self
            .graph()
            .storage()
            .edges()
            .wait_for_segment(edge_segment_id);

        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let edge_writer = self.edges.get_mut(edge_segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Edge segment {edge_segment_id} not found during replay_delete_edge"
                ))
            })?;

            let mut edge_writer = edge_writer.writer();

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
        // Insert node id into resolver.
        if let Some(ref name) = node_name {
            self.graph().gid_resolver.set(name.as_ref(), node_id)?;
        }

        // Make layer name -> id mapping available to both edge and node meta.
        if let Some(name) = layer_name.as_deref() {
            self.graph()
                .edge_meta()
                .layer_meta()
                .set_id(name, layer_id.0);

            self.graph()
                .node_meta()
                .layer_meta()
                .set_id(name, layer_id.0);
        }

        // Resolve segment and check LSN.
        let (segment_id, pos) = self.graph().storage().nodes().resolve_pos(node_id);
        self.resize_segments_to_vid(node_id);

        let segment = self.graph().storage().nodes().wait_for_segment(segment_id);
        let node_immut_lsn = segment.immut_lsn();
        let type_index_immut_lsn = self.node_type_index.immut_lsn();

        if type_index_immut_lsn < lsn {
            if let Some((_, node_type_id)) = node_type_and_id {
                if node_type_id != DEFAULT_NODE_TYPE_ID {
                    let mut index_writer = self.node_type_index.writer()?;
                    index_writer.insert(node_type_id, node_id);
                    index_writer.set_lsn(lsn);
                }
            }
        }

        // Replay this entry only if it doesn't exist in immut.
        if node_immut_lsn < lsn {
            let node_meta = self.graph().node_meta();

            unify_types(node_meta, &props, true)?;

            // Replay marks presence while holding segment locks. This is safe because
            // it runs before any read-locked graph exists.
            node_meta
                .temporal_prop_mapper()
                .mark_props_in_layer(layer_id, props.iter().map(|(_, id, _)| *id));

            // Set node type metadata early to prevent issues with borrowing node_writer.
            if let Some((ref node_type, node_type_id)) = node_type_and_id {
                node_meta
                    .node_type_meta()
                    .set_id(node_type.as_str(), node_type_id);
            }

            let node_segment = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_add_node"
                ))
            })?;

            let mut node_writer = node_segment.writer();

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

    fn replay_delete_node(
        &mut self,
        lsn: LSN,
        _transaction_id: TransactionID,
        t: EventTime,
        node_name: Option<GID>,
        node_id: VID,
        layer_name: Option<String>,
        layer_id: LayerId,
    ) -> Result<(), StorageError> {
        // Insert node id into resolver.
        if let Some(ref name) = node_name {
            self.graph().gid_resolver.set(name.as_ref(), node_id)?;
        }

        // Make layer name -> id mapping available to both edge and node meta.
        if let Some(name) = layer_name.as_deref() {
            self.graph()
                .edge_meta()
                .layer_meta()
                .set_id(name, layer_id.0);

            self.graph()
                .node_meta()
                .layer_meta()
                .set_id(name, layer_id.0);
        }

        // Resolve segment and check LSN.
        let (segment_id, pos) = self.graph().storage().nodes().resolve_pos(node_id);
        self.resize_segments_to_vid(node_id);

        let segment = self.graph().storage().nodes().wait_for_segment(segment_id);

        let immut_lsn = segment.immut_lsn();

        // Replay this entry only if it doesn't exist in immut.
        if immut_lsn < lsn {
            let node_segment = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_add_node"
                ))
            })?;

            let mut node_writer = node_segment.writer();

            if !node_writer.has_node(pos, STATIC_GRAPH_LAYER_ID) {
                node_writer.increment_seg_num_nodes();
            }

            if let Some(name) = node_name {
                node_writer.store_node_id(pos, name);
            }

            node_writer.delete(t, pos, layer_id);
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
        let (segment_id, pos) = self.graph().storage().nodes().resolve_pos(vid);
        self.resize_segments_to_vid(vid);

        let segment = self.graph().storage().nodes().wait_for_segment(segment_id);
        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let node_meta = self.graph().node_meta();

            unify_types(node_meta, &props, false)?;

            // Replay marks presence while holding segment locks. This is safe because
            // it runs before any read-locked graph exists.
            node_meta
                .metadata_mapper()
                .mark_props_in_layer(STATIC_GRAPH_LAYER_ID, props.iter().map(|(_, id, _)| *id));

            let node_writer = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_add_node_metadata"
                ))
            })?;

            let mut node_writer = node_writer.writer();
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
        let (segment_id, pos) = self.graph().storage().nodes().resolve_pos(vid);
        self.resize_segments_to_vid(vid);

        let segment = self.graph().storage().nodes().wait_for_segment(segment_id);
        let node_immut_lsn = segment.immut_lsn();
        let type_index_immut_lsn = self.node_type_index.immut_lsn();

        if type_index_immut_lsn < lsn && node_type_id != DEFAULT_NODE_TYPE_ID {
            let mut index_writer = self.node_type_index.writer()?;
            index_writer.insert(node_type_id, vid);
            index_writer.set_lsn(lsn);
        }

        if node_immut_lsn < lsn {
            let node_meta = self.graph().node_meta();

            node_meta
                .node_type_meta()
                .set_id(node_type.as_str(), node_type_id);

            let node_writer = self.nodes.get_mut(segment_id).ok_or_else(|| {
                StorageError::GenericFailure(format!(
                    "Node segment {segment_id} not found during replay_set_node_type"
                ))
            })?;

            let mut node_writer = node_writer.writer();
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
        let segment = self.graph().storage().graph_props().segment();
        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let graph_props_meta = self.graph().graph_props_meta();

            unify_types(graph_props_meta, &props, true)?;
            // Safe under segment locks: locked graphs never hold the graph-props presence bitset.
            graph_props_meta.temporal_prop_mapper().mark_props_in_layer(
                MemGraphPropSegment::DEFAULT_LAYER,
                props.iter().map(|(_, id, _)| *id),
            );

            let props = props.into_iter().map(|(_, id, prop)| (id, prop));
            let graph_props = &mut self.graph_props;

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
        let segment = self.graph().storage().graph_props().segment();
        let immut_lsn = segment.immut_lsn();

        if immut_lsn < lsn {
            let graph_props_meta = self.graph().graph_props_meta();

            unify_types(graph_props_meta, &props, false)?;
            // Safe under segment locks: locked graphs never hold the graph-props presence bitset.
            graph_props_meta.metadata_mapper().mark_props_in_layer(
                MemGraphPropSegment::DEFAULT_LAYER,
                props.iter().map(|(_, id, _)| *id),
            );

            let props = props.into_iter().map(|(_, id, prop)| (id, prop));
            let graph_props = &mut self.graph_props;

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
