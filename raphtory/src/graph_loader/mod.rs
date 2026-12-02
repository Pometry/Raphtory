//! Example datasets that can be loaded into raphtory graphs.
//!
//! Provides the `GraphLoader` trait and some default implementations for loading a graph.
//! This base class is used to load in-built graphs such as LOTR and Zachary's karate club.
//! It also provides a method to download a CSV file.
//!
//! # Examples
//!
//! Load a pre-built graph
//! ```rust,no_run
//! use raphtory::algorithms::metrics::degree::average_degree;
//! use raphtory::prelude::*;
//! use raphtory::graph_loader::lotr_graph::lotr_graph;
//!
//! let graph = lotr_graph();
//!
//! // Get the in-degree, out-degree of Gandalf
//! // The graph.node option returns a result of an option,
//! // so we need to unwrap the result and the option or
//! // we can use this if let instead
//! if let Some(gandalf) = graph.node("Gandalf") {
//!    println!("Gandalf in degree: {:?}", gandalf.in_degree());
//!   println!("Gandalf out degree: {:?}", gandalf.out_degree());
//! }
//!
//! // Run an average degree algorithm on the graph
//! println!("Average degree: {:?}", average_degree(&graph));
//! ```
//!
//! download a file without creating the graph
//!
//! ```rust,no_run
//! use raphtory::graph_loader::fetch_file;
//!
//! let path = fetch_file(
//!     "lotr.csv",
//!     true,
//!     "https://raw.githubusercontent.com/Raphtory/Data/main/lotr.csv",
//!     600
//! );
//!
//! // check if a file exists at the path
//! assert!(path.is_ok());
//! ```

use std::{
    env,
    io::{copy, Cursor},
    path::PathBuf,
    time::Duration,
};
use tempfile::NamedTempFile;

pub mod karate_club;
pub mod lotr_graph;

pub fn fetch_file(
    name: &str,
    tmp_save: bool,
    url: &str,
    timeout: u64,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let filepath = if tmp_save {
        let tmp_dir = env::temp_dir();
        tmp_dir.join(name)
    } else {
        PathBuf::from(name)
    };
    if !filepath.exists() {
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(timeout))
            .build()?;
        let response = client.get(url).send()?.error_for_status()?;
        let mut content = Cursor::new(response.bytes()?);
        let mut file = NamedTempFile::new()?;
        copy(&mut content, &mut file)?;
        if let Err(e) = file.persist(&filepath) {
            if !filepath.exists() {
                Err(e.error)?;
            }
        }
    }
    Ok(filepath)
}
