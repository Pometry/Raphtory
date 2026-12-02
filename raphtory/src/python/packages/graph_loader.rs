//! `GraphLoader` provides some default implementations for loading a pre-built graph.
//! This base class is used to load in-built graphs such as LOTR and Zachary's karate club.
use crate::python::graph::graph::PyGraph;
use pyo3::prelude::*;

/// Load the Lord of the Rings dataset into a graph.
/// The dataset is available at https://raw.githubusercontent.com/Raphtory/Data/main/lotr.csv
/// and is a list of interactions between characters in the Lord of the Rings books
/// and movies. The dataset is a CSV file with the following columns:
///
/// * src_id: The ID of the source character
/// * dst_id: The ID of the destination character
/// * time: The time of the interaction
///
/// Dataset statistics:
///    * Number of nodes (characters) 139
///    * Number of edges (interactions between characters) 701
///
/// Returns:
///     Graph: A Graph containing the LOTR dataset
#[pyfunction]
pub fn lotr_graph() -> PyResult<Py<PyGraph>> {
    PyGraph::py_from_db_graph(crate::graph_loader::lotr_graph::lotr_graph())
}

/// Same as `lotr_graph()` but with `race` and `gender` node metadata for the characters
/// listed in https://raw.githubusercontent.com/Raphtory/Data/main/lotr_properties.csv
///
/// Returns:
///     Graph: A Graph containing the LOTR dataset with node metadata
#[pyfunction]
pub fn lotr_graph_with_props() -> PyResult<Py<PyGraph>> {
    PyGraph::py_from_db_graph(crate::graph_loader::lotr_graph::lotr_graph_with_props())
}

/// `karate_club_graph` constructs a karate club graph.
///
/// This function uses the Zachary's karate club dataset to create
/// a graph object. Nodes represent members of the club, and edges
/// represent relationships between them. The `club` node metadata holds the club
/// each member joined after the split, either "Mr. Hi" or "Officer".
///
/// Background:
///     These are data collected from the members of a university karate club by Wayne
///     Zachary. The ZACHE matrix represents the presence or absence of ties among the members of the
///     club; the ZACHC matrix indicates the relative strength of the associations (number of
///     situations in and outside the club in which interactions occurred).
///     Zachary (1977) used these data and an information flow model of network conflict resolution
///     to explain the split-up of this group following disputes among the members.
///
/// Reference:
///   Zachary W. (1977). An information flow model for conflict and fission in small groups. Journal of Anthropological Research, 33, 452-473.
///
/// Returns:
///     Graph: A Graph containing the karate club network
#[pyfunction]
#[pyo3(signature = ())]
pub fn karate_club_graph() -> PyResult<Py<PyGraph>> {
    PyGraph::py_from_db_graph(crate::graph_loader::karate_club::karate_club_graph())
}
