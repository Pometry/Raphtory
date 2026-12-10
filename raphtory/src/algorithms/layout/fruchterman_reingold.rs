use crate::{
    algorithms::layout::NodeVectors,
    db::api::state::{GenericNodeState, TypedNodeState},
    errors::GraphError,
    prelude::{GraphViewOps, NodeViewOps},
};
use glam::DVec2;
use quad_rand::RandomRange;
use raphtory_api::core::entities::GID;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, PartialEq, Serialize, Deserialize, Debug, Default)]
pub struct CoordinateState {
    coordinates: [f64; 2],
}

/// Return the position of the nodes after running Fruchterman Reingold algorithm on the `graph`
pub fn fruchterman_reingold_unbounded<'graph, G: GraphViewOps<'graph>>(
    g: &G,
    iter_count: u64,
    scale: f64,
    node_start_size: f64,
    cooloff_factor: f64,
    dt: f64,
) -> Result<TypedNodeState<'graph, CoordinateState, G>, GraphError> {
    let mut positions = init_positions(g, node_start_size);
    let mut velocities = init_velocities(g);

    for _index in 0..iter_count {
        positions = update_positions(&positions, &mut velocities, g, scale, cooloff_factor, dt);
    }

    let res: Vec<_> = g
        .nodes()
        .par_iter()
        .map(|node| positions.get(&node.id()).unwrap().to_array())
        .collect();

    GenericNodeState::new_from_eval(g.clone(), res, None).map(TypedNodeState::new)
}

fn update_positions<'graph, G: GraphViewOps<'graph>>(
    old_positions: &NodeVectors,
    velocities: &mut NodeVectors,
    graph: &G,
    scale: f64,
    cooloff_factor: f64,
    dt: f64,
) -> NodeVectors {
    let mut new_positions: NodeVectors = NodeVectors::default();

    for (id, old_position) in old_positions {
        // force that will be applied to the node
        let mut force = DVec2::ZERO;

        force += compute_repulsion(id, scale, old_positions);
        force += compute_attraction(id, scale, old_positions, graph);

        let velocity = velocities.get_mut(id).unwrap();

        *velocity += force * dt;
        *velocity *= cooloff_factor;

        let new_position = *old_position + *velocity * dt;
        new_positions.insert(id.clone(), new_position);
    }
    new_positions
}

fn compute_repulsion(id: &GID, scale: f64, old_positions: &NodeVectors) -> DVec2 {
    let mut force = DVec2::ZERO;
    let position = old_positions.get(id).unwrap();

    for (alt_id, alt_position) in old_positions {
        if alt_id != id {
            force += -((scale * scale) / position.distance(*alt_position))
                * unit_vector(*position, *alt_position);
        }
    }

    force
}

fn compute_attraction<'graph, G: GraphViewOps<'graph>>(
    id: &GID,
    scale: f64,
    old_positions: &NodeVectors,
    graph: &G,
) -> DVec2 {
    let mut force = DVec2::ZERO;
    let node = graph.node(id).unwrap();
    let position = old_positions.get(id).unwrap();

    for alt_node in node.neighbours() {
        let alt_position = old_positions.get(&alt_node.id()).unwrap();
        force += (position.distance_squared(*alt_position) / scale)
            * unit_vector(*position, *alt_position);
    }

    force
}

fn unit_vector(a: DVec2, b: DVec2) -> DVec2 {
    (b - a).normalize_or_zero()
}

fn init_velocities<'graph, G: GraphViewOps<'graph>>(graph: &G) -> NodeVectors {
    graph
        .nodes()
        .iter()
        .map(|node| (node.id(), DVec2::ZERO))
        .collect()
}

fn init_positions<'graph, G: GraphViewOps<'graph>>(graph: &G, node_start_size: f64) -> NodeVectors {
    let half_node_start_width = node_start_size / 2.0;
    graph
        .nodes()
        .iter()
        .map(|node| {
            let position = DVec2::new(
                RandomRange::gen_range(-half_node_start_width, half_node_start_width),
                RandomRange::gen_range(-half_node_start_width, half_node_start_width),
            );
            (node.id(), position)
        })
        .collect()
}
