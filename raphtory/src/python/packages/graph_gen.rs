//! Provides functionality for generating graphs for testing and benchmarking.
//! Allows us to generate graphs using the preferential attachment model and
//! the random attachment model.
use crate::{
    graphgen::{
        preferential_attachment::ba_preferential_attachment as pa,
        random_attachment::random_attachment as ra,
    },
    python::graph::graph::PyGraph,
};
use pyo3::prelude::*;

/// Generates a graph using the random attachment model
///
/// This function is a graph generation model based upon:
/// Callaway, Duncan S., et al. "Are randomly grown graphs really random?."
/// Physical Review E 64.4 (2001): 041902.
///
/// At each step one new node is added, with edges from it to `edges_per_step` distinct existing nodes
/// drawn uniformly at random (without replacement).
/// If the graph has fewer than `edges_per_step` nodes, nodes are added first until it has that many.
/// Timestamps continue from the graph's latest time (0 for an empty graph), increasing by 1 for each node added.
///
/// Arguments:
///   g (Graph): The graph you wish to add nodes and edges to
///   nodes_to_add (int): The number of nodes to add, one per step
///   edges_per_step (int): The amount of edges a joining node should add to the graph
///   seed (list[int], optional): Seed for the random number generator, a list of exactly 32 ints each in 0-255
///
/// Returns:
///  None:
#[pyfunction]
#[pyo3[signature = (g, nodes_to_add, edges_per_step, seed=None)]]
pub fn random_attachment(
    g: &PyGraph,
    nodes_to_add: usize,
    edges_per_step: usize,
    seed: Option<[u8; 32]>,
) {
    ra(&g.graph, nodes_to_add, edges_per_step, seed);
}

/// Generates a graph using the preferential attachment model.
///
/// Given a graph this function will add a user defined number of nodes, each with a user
/// defined number of edges.
/// This is an iterative algorithm where at each `step` a node is added and its neighbours are
/// chosen from the pool of nodes already within the network.
/// For this model the neighbours are chosen proportionally based upon their degree, favouring
/// nodes with higher degree (more connections).
/// This sampling is conducted without replacement.
///
/// Each new node gets edges from it to `edges_per_step` distinct existing nodes.
///
/// **Note:** Before generation begins, if the graph has fewer than `edges_per_step + 1` nodes, nodes are added
/// until it has that many, and if it has fewer than `edges_per_step` edges, a chain of edges linking
/// consecutive nodes is added. These are added at the graph's latest time (0 for an empty graph); each
/// later step adds its node and edges at the next timestamp.
///
/// Arguments:
///    g (Graph): The graph you wish to add nodes and edges to
///    nodes_to_add (int): The number of nodes to add, one per step
///    edges_per_step (int): The amount of edges a joining node should add to the graph
///    seed (list[int], optional): Seed for the random number generator, a list of exactly 32 ints each in 0-255
///
/// Returns:
///     None:
#[pyfunction]
#[pyo3[signature = (g, nodes_to_add, edges_per_step, seed=None)]]
pub fn ba_preferential_attachment(
    g: &PyGraph,
    nodes_to_add: usize,
    edges_per_step: usize,
    seed: Option<[u8; 32]>,
) {
    pa(&g.graph, nodes_to_add, edges_per_step, seed);
}
