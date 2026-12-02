//! Load the Lord of the Rings dataset into a graph.
//! The dataset is available at https://raw.githubusercontent.com/Raphtory/Data/main/lotr.csv
//! and is a list of interactions between characters in the Lord of the Rings books
//! and movies. The dataset is a CSV file with the following columns:
//!
//! - src_id: The ID of the source character
//! - dst_id: The ID of the destination character
//! - time: The time of the interaction (in page)
//!
//! ## Dataset statistics
//! * Number of nodes (characters) 139
//! * Number of edges (interactions) 701
//!
//! Example:
//! ```rust,no_run
//! use raphtory::graph_loader::lotr_graph::lotr_graph;
//! use raphtory::prelude::*;
//!
//! let graph = lotr_graph();
//!
//! println!("The graph has {:?} nodes", graph.count_nodes());
//! println!("The graph has {:?} edges", graph.count_edges());
//! ```
use crate::{graph_loader::fetch_file, prelude::*};
use std::{fs, path::PathBuf};

/// Downloads the LOTR.csv file from Github
/// and returns the path to the file
///
/// Returns:
/// - A PathBuf to the LOTR.csv file
pub fn lotr_file() -> Result<PathBuf, Box<dyn std::error::Error>> {
    fetch_file(
        "lotr.csv",
        true,
        "https://raw.githubusercontent.com/Raphtory/Data/main/lotr.csv",
        600,
    )
}

/// Downloads the lotr_properties.csv file from Github
/// and returns the path to the file
fn lotr_properties_file() -> Result<PathBuf, Box<dyn std::error::Error>> {
    fetch_file(
        "lotr_properties.csv",
        true,
        "https://raw.githubusercontent.com/Raphtory/Data/main/lotr_properties.csv",
        600,
    )
}

/// Reads the rows of a three-column CSV file without a header
fn read_rows(path: PathBuf) -> Vec<[String; 3]> {
    fs::read_to_string(path)
        .expect("Failed to read CSV data file")
        .lines()
        .filter_map(|line| {
            let mut cols = line.split(',').map(|c| c.trim().to_string());
            Some([cols.next()?, cols.next()?, cols.next()?])
        })
        .collect()
}

/// Constructs a graph from the LOTR dataset
/// Including all edges, nodes and timestamps
///
/// Returns:
/// - A Graph containing the LOTR dataset
pub fn lotr_graph() -> Graph {
    let g = Graph::new();
    for [src, dst, time] in read_rows(lotr_file().unwrap()) {
        let time: i64 = time.parse().expect("Invalid time in lotr.csv");
        g.add_node(time, src.as_str(), NO_PROPS, None, None)
            .unwrap();
        g.add_node(time, dst.as_str(), NO_PROPS, None, None)
            .unwrap();
        g.add_edge(time, src.as_str(), dst.as_str(), NO_PROPS, None)
            .unwrap();
    }
    g
}

/// Constructs a graph from the LOTR dataset
/// with `race` and `gender` node metadata for some of the characters
///
/// Returns:
/// - A Graph containing the LOTR dataset
pub fn lotr_graph_with_props() -> Graph {
    let g = lotr_graph();
    for [name, race, gender] in read_rows(lotr_properties_file().unwrap()) {
        if let Some(node) = g.node(name) {
            node.add_metadata([("race", race), ("gender", gender)])
                .unwrap();
        }
    }
    g
}
