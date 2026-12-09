//! What a bulk load that fails part-way leaves in the graph.
use arrow::array::{Int64Array, StringArray, UInt64Array};
use itertools::Itertools;
use raphtory::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::{
            edges::{load_edges_from_df, ColumnNames},
            nodes::load_nodes_from_df,
        },
    },
    errors::{GraphError, LoadError},
    prelude::*,
};
use raphtory_api::core::entities::GID;
use std::sync::Arc;

fn load_typed_nodes(g: &Graph, ids: Vec<u64>, types: Vec<&str>) -> GraphError {
    let times = (1..=ids.len() as i64).collect_vec();
    let num_rows = ids.len();
    let df = DFView {
        names: ["id", "node_type", "time"].map(String::from).to_vec(),
        chunks: vec![Ok::<_, GraphError>(DFChunk {
            chunk: vec![
                Arc::new(UInt64Array::from(ids)),
                Arc::new(StringArray::from(types)),
                Arc::new(Int64Array::from(times)),
            ],
        })]
        .into_iter(),
        num_rows: Some(num_rows),
    };
    load_nodes_from_df(
        df,
        "time",
        None,
        "id",
        &[],
        &[],
        None,
        None,
        Some("node_type"),
        g,
        true,
        None,
        None,
        None,
    )
    .unwrap_err()
}

fn assert_conflicting_type(err: &GraphError) {
    assert!(
        matches!(
            err,
            GraphError::LoadError {
                source: LoadError::ConflictingNodeType { .. }
            }
        ),
        "{err}"
    );
}

fn sorted_ids(g: &Graph) -> Vec<GID> {
    g.nodes().id().collect_vec().into_iter().sorted().collect()
}

/// Node 1 takes a row, then its second type fails the load. The node keeps its first type and
/// can be listed and written to.
#[test]
fn a_node_load_failing_on_a_repeated_id_keeps_the_ids_it_took() {
    let g = Graph::new();
    g.add_node(0, 10u64, NO_PROPS, None, None).unwrap();

    let err = load_typed_nodes(&g, vec![1, 1], vec!["a", "b"]);
    assert_conflicting_type(&err);

    g.add_node(1, 2u64, NO_PROPS, None, None).unwrap();
    assert_eq!(sorted_ids(&g), [GID::U64(1), GID::U64(2), GID::U64(10)]);
    assert_eq!(g.count_nodes(), 3);
    assert_eq!(g.node(1).unwrap().node_type().as_deref(), Some("a"));
    let typed = g.nodes().type_filter(["a"]).id().collect_vec();
    assert_eq!(typed, [GID::U64(1)]);

    g.add_node(3, 1u64, NO_PROPS, None, None).unwrap();
    assert_eq!(g.node(1).unwrap().history().t().collect(), vec![3]);
}

/// The type conflict is on an existing node, while other rows of the chunk have already taken
/// rows for new nodes.
#[test]
fn a_node_load_failing_on_an_existing_node_keeps_the_new_ids() {
    let g = Graph::new();
    g.add_node(0, 10u64, NO_PROPS, Some("x"), None).unwrap();

    let err = load_typed_nodes(&g, vec![5, 6, 10], vec!["a", "a", "b"]);
    assert_conflicting_type(&err);

    assert_eq!(sorted_ids(&g), [GID::U64(5), GID::U64(6), GID::U64(10)]);
    let typed = g
        .nodes()
        .type_filter(["a"])
        .id()
        .collect_vec()
        .into_iter()
        .sorted()
        .collect_vec();
    assert_eq!(typed, [GID::U64(5), GID::U64(6)]);
    assert_eq!(g.node(10).unwrap().node_type().as_deref(), Some("x"));
}

/// A missing time fails an edge load before it takes rows for the new endpoints.
#[test]
fn an_edge_load_failing_on_a_missing_time_adds_no_nodes() {
    let g = Graph::new();
    g.add_node(0, 10u64, NO_PROPS, None, None).unwrap();

    let df = DFView {
        names: ["src", "dst", "time"].map(String::from).to_vec(),
        chunks: vec![Ok::<_, GraphError>(DFChunk {
            chunk: vec![
                Arc::new(UInt64Array::from(vec![1u64, 2])),
                Arc::new(UInt64Array::from(vec![2u64, 3])),
                Arc::new(Int64Array::from(vec![Some(1i64), None])),
            ],
        })]
        .into_iter(),
        num_rows: Some(2),
    };
    let err = load_edges_from_df(
        df,
        ColumnNames::new("time", None, "src", "dst", None),
        true,
        &[],
        &[],
        None,
        None,
        &g,
        false,
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            GraphError::LoadError {
                source: LoadError::MissingTimeError
            }
        ),
        "{err}"
    );

    assert_eq!(sorted_ids(&g), [GID::U64(10)]);
    g.add_edge(1, 1u64, 2u64, NO_PROPS, None).unwrap();
    assert_eq!(sorted_ids(&g), [GID::U64(1), GID::U64(2), GID::U64(10)]);
}
