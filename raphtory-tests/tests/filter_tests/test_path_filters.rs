use ahash::HashMap;
use itertools::Itertools;
use raphtory::{
    db::{
        api::view::Select,
        graph::views::filter::model::{
            graph_filter::GraphFilter, ComposableFilter, ExplodedEdgeFilter, PropertyExprFactory,
            ViewWrapOps,
        },
    },
    errors::GraphError,
    prelude::*,
};

fn test_graph() -> Graph {
    let g = Graph::new();
    g.add_node(0, 0, [("p1", 0), ("p2", 1)], Some("0"), None)
        .unwrap();
    g.add_node(1, 1, [("p1", 1), ("p2", 2)], Some("1"), None)
        .unwrap();
    g.add_node(0, 100, [("p1", 100), ("p2", 101)], None, None)
        .unwrap();
    g.add_node(10, 1, NO_PROPS, None, None).unwrap();

    g.add_edge(0, 0, 1, [("p1", 1), ("p2", 12)], Some("0"))
        .unwrap();
    g.add_edge(1, 1, 0, [("p1", 10), ("p2", 21)], None).unwrap();
    g.add_edge(100, 0, 100, [("p1", 100), ("p2", 1100)], None)
        .unwrap();
    g.add_edge(101, 0, 100, [("p1", 101), ("p2", 1101)], None)
        .unwrap();
    g
}

#[test]
fn test_path_from_node_property_filter() {
    let g = test_graph();
    let n = g.node(0).unwrap();
    let ids: Vec<_> = n
        .window(0, 5)
        .neighbours()
        .select(NodeFilter.property("p1").eq(0))
        .unwrap()
        .id()
        .collect();
    // make sure we actually look at the correct endpoint
    assert!(ids.is_empty());

    let ids: HashMap<_, _> = g
        .window(0, 5)
        .nodes()
        .neighbours()
        .select(NodeFilter.property("p1").eq(0))
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![]),
            (GID::U64(1), vec![GID::U64(0)]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_from_graph_property_filter() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .window(0, 5)
        .nodes()
        .neighbours()
        .select(NodeFilter.property("p1").eq(0))
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![]),
            (GID::U64(1), vec![GID::U64(0)]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_from_node_mixed_and() {
    let g = test_graph();
    let n = g.node(0).unwrap();
    let ids: Vec<_> = n
        .out_neighbours()
        .select(
            NodeFilter
                .property("p1")
                .eq(1)
                .and(EdgeFilter.property("p2").lt(100)),
        )
        .unwrap()
        .id()
        .collect();
    assert_eq!(ids, [1]);
}

#[test]
fn test_path_from_graph_mixed_and() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(
            NodeFilter
                .property("p1")
                .eq(1)
                .and(EdgeFilter.property("p2").lt(100)),
        )
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![GID::U64(1)]),
            (GID::U64(1), vec![]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_from_node_mixed_or() {
    let g = test_graph();
    let n = g.node(0).unwrap();
    let ids: Vec<_> = n
        .out_neighbours()
        .select(
            NodeFilter
                .property("p1")
                .eq(100)
                .or(EdgeFilter.property("p2").lt(100)),
        )
        .unwrap()
        .id()
        .sorted()
        .collect();
    assert_eq!(ids, [1, 100]);
}

#[test]
fn test_path_from_graph_mixed_or() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(
            NodeFilter
                .property("p1")
                .eq(100)
                .or(EdgeFilter.property("p2").lt(100)),
        )
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.sorted().collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![GID::U64(1), GID::U64(100)]),
            (GID::U64(1), vec![GID::U64(0)]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_from_node_window() {
    let g = test_graph();
    let n = g.node(0).unwrap();
    let ids: Vec<_> = n
        .out_neighbours()
        .select(GraphFilter.window(0, 2))
        .unwrap()
        .id()
        .collect();
    assert_eq!(ids, [1]);
}

#[test]
fn test_path_from_graph_window() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(GraphFilter.window(0, 2))
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![GID::U64(1)]),
            (GID::U64(1), vec![GID::U64(0)]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_form_node_view_with_and() {
    let g = test_graph();
    let node0 = g.node(0).unwrap();
    let ids: Vec<_> = node0
        .out_neighbours()
        .select(
            GraphFilter
                .window(0, 2)
                .and(NodeFilter.property("p1").eq(100)),
        )
        .unwrap()
        .id()
        .collect();
    dbg!(&ids);
    assert!(ids.is_empty());
}

#[test]
fn test_path_from_graph_view_with_and() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(
            GraphFilter
                .window(0, 2)
                .and(NodeFilter.property("p1").eq(100)),
        )
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![]),
            (GID::U64(1), vec![]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_form_node_view_with_or() {
    let g = test_graph();
    let node0 = g.node(0).unwrap();
    let ids: Vec<_> = node0
        .out_neighbours()
        .select(
            GraphFilter
                .window(0, 2)
                .or(NodeFilter.property("p1").eq(100)),
        )
        .unwrap()
        .id()
        .sorted()
        .collect();
    assert_eq!(ids, vec![1, 100])
}

#[test]
fn test_path_from_graph_view_with_or() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(
            GraphFilter
                .window(0, 2)
                .or(NodeFilter.property("p1").eq(100)),
        )
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.sorted().collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![GID::U64(1), GID::U64(100)]),
            (GID::U64(1), vec![GID::U64(0)]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_path_from_node_view_with_not() {
    let g = test_graph();
    let node0 = g.node(0).unwrap();
    let ids: Vec<_> = node0
        .out_neighbours()
        .select(GraphFilter.window(0, 2).not())
        .unwrap()
        .id()
        .collect();
    assert_eq!(ids, vec![100])
}

#[test]
fn test_path_from_graph_view_with_not() {
    let g = test_graph();

    let ids: HashMap<_, _> = g
        .nodes()
        .out_neighbours()
        .select(GraphFilter.window(0, 2).not())
        .unwrap()
        .id()
        .map(|(n, nn)| (n.id(), nn.collect::<Vec<_>>()))
        .collect();

    assert_eq!(
        ids,
        HashMap::from_iter([
            (GID::U64(0), vec![GID::U64(100)]),
            (GID::U64(1), vec![]),
            (GID::U64(100), vec![])
        ])
    )
}

#[test]
fn test_nested_and() {
    let g = test_graph();
    let node0 = g.node(0).unwrap();
    let ids: Vec<_> = node0
        .out_neighbours()
        .select(
            NodeFilter
                .property("p1")
                .eq(1)
                .and(EdgeFilter.property("p2").lt(100))
                .or(EdgeFilter.property("p2").gt(5000)),
        )
        .unwrap()
        .id()
        .collect();

    assert_eq!(ids, vec![1])
}

#[test]
fn test_type_filter() {
    let g = test_graph();
    let n = g.node(0).unwrap();
    let ids: Vec<_> = n
        .out_neighbours()
        .select(GraphFilter.subgraph_node_types(["0"]))
        .unwrap()
        .id()
        .collect();
    assert!(ids.is_empty());

    let ids: Vec<_> = n
        .out_neighbours()
        .select(GraphFilter.subgraph_node_types(["1"]))
        .unwrap()
        .id()
        .collect();
    assert_eq!(ids, [1]);
}

#[test]
fn test_exploded_filter_is_err() {
    let g = test_graph();
    let node0 = g.node(0).unwrap();
    let err = node0
        .neighbours()
        .select(
            GraphFilter
                .default_layer()
                .and(ExplodedEdgeFilter.property("p1").gt(100)),
        )
        .unwrap_err();
    assert!(matches!(err, GraphError::NotPathFilter));

    let err = node0
        .neighbours()
        .select(ExplodedEdgeFilter.property("p1").gt(100))
        .unwrap_err();
    assert!(matches!(err, GraphError::NotPathFilter));

    let err = g
        .nodes()
        .neighbours()
        .select(ExplodedEdgeFilter.property("p1").gt(101))
        .unwrap_err();
    assert!(matches!(err, GraphError::NotPathFilter));

    let err = g
        .nodes()
        .neighbours()
        .select(ExplodedEdgeFilter.property("p1").gt(101).not())
        .unwrap_err();
    assert!(matches!(err, GraphError::NotPathFilter));
}

#[test]
fn test_node_select_with_edge_filter_is_err() {
    let g = test_graph();
    assert!(g
        .nodes()
        .select(
            EdgeFilter
                .property("p1")
                .gt(5)
                .or(GraphFilter.window(0, 2))
                .not()
        )
        .is_err());

    assert!(g
        .nodes()
        .select((EdgeFilter.property("p2").gt(5).or(GraphFilter.window(0, 2))).not())
        .is_err())
}
