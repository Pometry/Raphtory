use crate::model::schema::{layer_schema::LayerSchema, node_schema::NodeSchema};
use dynamic_graphql::SimpleObject;
use itertools::Itertools;
use raphtory::{db::api::view::DynamicGraph, prelude::*};
use raphtory_storage::core_ops::CoreGraphOps;

/// The node types and edge layers of a graph, with their property and metadata keys.
#[derive(SimpleObject)]
pub struct GraphSchema {
    /// One schema per node type.
    pub(crate) nodes: Vec<NodeSchema>,
    /// One schema per edge layer in the view.
    layers: Vec<LayerSchema<DynamicGraph>>,
}

impl GraphSchema {
    pub fn new(graph: &DynamicGraph) -> Self {
        let node_types = graph.node_meta().node_type_meta().ids();
        let nodes = node_types
            .map(|node_type| NodeSchema::new(node_type, graph.clone()))
            .collect();

        let layers = graph
            .unique_layers()
            .filter_map(|layer| {
                let layer_id = graph.get_layer_id(layer.as_ref())?;
                Some(LayerSchema::new(graph.clone(), layer_id))
            })
            .collect_vec();

        GraphSchema { nodes, layers }
    }
}
