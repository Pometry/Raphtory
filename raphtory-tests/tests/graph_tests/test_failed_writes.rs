//! What a write that fails part-way leaves in the graph.
use arrow::array::{Int64Array, StringArray, UInt64Array};
use itertools::Itertools;
use raphtory::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::nodes::load_nodes_from_df,
    },
    errors::{GraphError, LoadError},
    prelude::*,
};
use raphtory_api::core::entities::GID;
use std::sync::Arc;

/// A node load that fails after it has taken a row for a new node, before that node's id is
/// stored, adds no node: listing skips the row, and the nodes written after it are listed.
// Fails today: listing the nodes panics with "GID should be present".
#[test]
fn a_row_taken_by_a_failed_node_load_is_skipped_when_listing() {
    let g = Graph::new();
    g.add_node(0, 10u64, NO_PROPS, None, None).unwrap();

    // Node 1 is new and takes a row; its second type then fails the load before the id is stored.
    let df = DFView {
        names: ["id", "node_type", "time"].map(String::from).to_vec(),
        chunks: vec![Ok::<_, GraphError>(DFChunk {
            chunk: vec![
                Arc::new(UInt64Array::from(vec![1u64, 1])),
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![1i64, 2])),
            ],
        })]
        .into_iter(),
        num_rows: Some(2),
    };
    let err = load_nodes_from_df(
        df,
        "time",
        None,
        "id",
        &[],
        &[],
        None,
        None,
        Some("node_type"),
        &g,
        true,
        None,
        None,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            GraphError::LoadError {
                source: LoadError::ConflictingNodeType { .. }
            }
        ),
        "{err}"
    );

    g.add_node(1, 2u64, NO_PROPS, None, None).unwrap();
    let ids = g.nodes().id().collect_vec();
    assert_eq!(
        ids.into_iter().sorted().collect_vec(),
        [GID::U64(2), GID::U64(10)]
    );
    assert_eq!(g.count_nodes(), 2);
}
