use raphtory::{
    db::{
        api::view::{
            filter_ops::{Filter, Select},
            DynamicGraph, IntoDynamic, StaticGraphViewOps,
        },
        graph::{
            edges::{EdgeItem, Edges},
            views::{
                deletion_graph::PersistentGraph,
                filter::model::{
                    edge_filter::EdgeFilter,
                    exploded_edge_filter::ExplodedEdgeFilter,
                    expr::{EdgeLeaf, Expr, NodeLeaf},
                    graph_filter::GraphFilter,
                    node_filter::{NodeFilter, NodeFilterFactory},
                    ComposableFilter, EdgeViewFilterOps, PropertyExprFactory, ViewWrapOps,
                },
            },
        },
    },
    prelude::{
        AdditionOps, DeletionOps, EdgeViewOps, EntityExprFilterOps, Graph, GraphViewOps,
        NodeViewOps, TimeOps, NO_PROPS,
    },
};
use raphtory_api::core::storage::timeindex::AsTime;

/// a→b @1 [x] w=1 · a→b @7 [y] w=7 · b→c @2 [x] w=2
fn graph() -> Graph {
    let g = Graph::new();
    g.add_edge(1, "a", "b", [("w", 1i64)], Some("x")).unwrap();
    g.add_edge(7, "a", "b", [("w", 7i64)], Some("y")).unwrap();
    g.add_edge(2, "b", "c", [("w", 2i64)], Some("x")).unwrap();
    g
}

fn exploded<'graph, G: GraphViewOps<'graph>, K: EdgeItem>(
    edges: &Edges<'graph, G, K>,
) -> Vec<(String, String, i64)> {
    edges
        .explode()
        .iter()
        .map(|e| (e.src().name(), e.dst().name(), e.time().unwrap().t()))
        .collect()
}

#[test]
fn plain_node_predicate_is_decided_per_edge() {
    let g = graph();
    let selected = g
        .edges()
        .select(NodeFilter.name().ne("c"))
        .unwrap()
        .explode()
        .iter()
        .map(|e| (e.src().name(), e.dst().name(), e.time().unwrap().t()))
        .collect::<Vec<_>>();
    assert_eq!(
        selected,
        vec![
            ("a".to_string(), "b".to_string(), 1),
            ("a".to_string(), "b".to_string(), 7)
        ]
    );
}

/// A view used as an edge predicate decides membership once per edge: the
/// layers and exploded instances of a kept edge all pass, so exploding
/// after the selection lists every instance, including those outside the
/// window. Narrowing the instances is what a graph view is for.
#[test]
fn a_view_predicate_decides_per_edge() {
    let g = graph();
    let selected = g
        .edges()
        .select(GraphFilter.window(0, 5))
        .unwrap()
        .explode()
        .iter()
        .map(|e| (e.src().name(), e.dst().name(), e.time().unwrap().t()))
        .collect::<Vec<_>>();
    assert_eq!(
        selected,
        vec![
            ("a".to_string(), "b".to_string(), 1),
            ("a".to_string(), "b".to_string(), 7),
            ("b".to_string(), "c".to_string(), 2)
        ]
    );

    let narrowed = g
        .window(0, 5)
        .edges()
        .explode()
        .iter()
        .map(|e| (e.src().name(), e.dst().name(), e.time().unwrap().t()))
        .collect::<Vec<_>>();
    assert_eq!(
        narrowed,
        vec![
            ("a".to_string(), "b".to_string(), 1),
            ("b".to_string(), "c".to_string(), 2)
        ]
    );
}

/// `select` asks its question of the items of the collection it is called
/// on: once per edge on edges, once per exploded edge on exploded edges.
/// The predicate's kind plays no part.
#[test]
fn select_asks_about_the_items_of_the_collection() {
    let g = graph();
    let ab = |t| ("a".to_string(), "b".to_string(), t);
    let bc = |t| ("b".to_string(), "c".to_string(), t);

    // a view on a collection of edges keeps the edges active in it, and
    // every exploded edge of a kept edge; on exploded edges it keeps the
    // exploded edges inside it
    let window = || GraphFilter.window(0, 5);
    let edges = g.edges().select(window()).unwrap();
    assert_eq!(exploded(&edges), vec![ab(1), ab(7), bc(2)]);
    let instances = g.edges().explode().select(window()).unwrap();
    assert_eq!(exploded(&instances), vec![ab(1), bc(2)]);

    // an exploded-edge predicate on a collection of edges keeps the edges
    // with a passing exploded edge, and all of their exploded edges
    let seven = || ExplodedEdgeFilter.property("w").eq(7i64);
    let edges = g.edges().select(seven()).unwrap();
    assert_eq!(exploded(&edges), vec![ab(1), ab(7)]);
    let instances = g.edges().explode().select(seven()).unwrap();
    assert_eq!(exploded(&instances), vec![ab(7)]);

    // an edge predicate reads the edge's latest value on edges, and each
    // exploded edge's own value on exploded edges
    let latest_seven = || EdgeFilter.property("w").eq(7i64);
    let edges = g.edges().select(latest_seven()).unwrap();
    assert_eq!(exploded(&edges), vec![ab(1), ab(7)]);
    let instances = g.edges().explode().select(latest_seven()).unwrap();
    assert_eq!(exploded(&instances), vec![ab(7)]);
}

/// A view on a collection is the `exists()` test of the collection's items,
/// read through the same views: once per edge on edges, once per exploded
/// edge on exploded edges.
#[test]
fn a_view_on_a_collection_is_its_exists_test() {
    let g = graph();
    let ab = |t| ("a".to_string(), "b".to_string(), t);
    let bc = |t| ("b".to_string(), "c".to_string(), t);

    let view = g.edges().select(GraphFilter.window(0, 5)).unwrap();
    let exists = g.edges().select(EdgeFilter.window(0, 5).exists()).unwrap();
    assert_eq!(exploded(&view), vec![ab(1), ab(7), bc(2)]);
    assert_eq!(exploded(&exists), exploded(&view));
    let view = g.edges().select(GraphFilter.layers("y")).unwrap();
    let exists = g.edges().select(EdgeFilter.layers("y").exists()).unwrap();
    assert_eq!(exploded(&view), vec![ab(1), ab(7)]);
    assert_eq!(exploded(&exists), exploded(&view));

    let view = g
        .edges()
        .explode()
        .select(GraphFilter.window(0, 5))
        .unwrap();
    let exists = g
        .edges()
        .explode()
        .select(ExplodedEdgeFilter.window(0, 5).exists())
        .unwrap();
    assert_eq!(exploded(&view), vec![ab(1), bc(2)]);
    assert_eq!(exploded(&exists), exploded(&view));
    let view = g.edges().explode().select(GraphFilter.layers("y")).unwrap();
    let exists = g
        .edges()
        .explode()
        .select(ExplodedEdgeFilter.layers("y").exists())
        .unwrap();
    assert_eq!(exploded(&view), vec![ab(7)]);
    assert_eq!(exploded(&exists), exploded(&view));
}

/// `exists()` asks about the views written before it; with none, it asks
/// about the graph the filter is applied to, so on a collection of that graph
/// it keeps every item and its negation keeps none: on nodes, edges and
/// exploded edges.
#[test]
fn exists_without_a_view_is_existence_in_the_graph_it_is_applied_to() {
    let g = graph();
    let windowed = g.window(0, 5);
    let mut names: Vec<String> = windowed
        .nodes()
        .select(NodeFilter.exists())
        .unwrap()
        .name()
        .collect();
    names.sort();
    assert_eq!(names, ["a", "b", "c"]);
    assert_eq!(
        windowed
            .nodes()
            .select(NodeFilter.exists().not())
            .unwrap()
            .len(),
        0
    );
    let edges = windowed.edges();
    let exists = windowed.edges().select(EdgeFilter.exists()).unwrap();
    assert_eq!(exploded(&exists), exploded(&edges));
    let exists = windowed
        .edges()
        .explode()
        .select(ExplodedEdgeFilter.exists())
        .unwrap();
    assert_eq!(exploded(&exists), exploded(&edges));
    assert_eq!(
        windowed
            .edges()
            .select(EdgeFilter.exists().not())
            .unwrap()
            .len(),
        0
    );
}

/// A window on a node collection keeps every node, so `exists()` with no
/// view is what drops the nodes with nothing in the window: a→b @7 is the only
/// event in [5, 10), so c goes.
fn edge_names<'graph, G: GraphViewOps<'graph>>(edges: Edges<'graph, G>) -> Vec<(String, String)> {
    edges
        .iter()
        .map(|e| (e.src().name(), e.dst().name()))
        .collect()
}

/// a→b passes `~(update & heavy)` through its update at 1, where w is 1: the
/// `not` reaches the update test and asks each update, as on a filtered graph.
#[test]
fn a_negated_mix_of_an_update_test_and_an_edge_test_asks_each_update() {
    let g = graph();
    let update = || ExplodedEdgeFilter.property("w").gt(3i64);
    let heavy = || EdgeFilter.property("w").gt(3i64);
    let expected = [("a".to_string(), "b".to_string()), ("b".into(), "c".into())];
    let negated = update().and(heavy()).not();
    assert_eq!(
        edge_names(g.edges().select(negated.clone()).unwrap()),
        expected
    );
    assert_eq!(edge_names(g.filter(negated).unwrap().edges()), expected);
    let distributed = update().not().or(heavy().not());
    assert_eq!(edge_names(g.edges().select(distributed).unwrap()), expected);
}

#[test]
fn exists_without_a_view_on_a_windowed_node_collection_is_existence_in_the_window() {
    let g = graph();
    let nodes = g.nodes().window(5, 10);
    assert_eq!(nodes.len(), 3);
    let mut names: Vec<String> = nodes.select(NodeFilter.exists()).unwrap().name().collect();
    names.sort();
    assert_eq!(names, ["a", "b"]);
}

fn check_scoped_exploded_activity<G: StaticGraphViewOps + AdditionOps>(g: G) {
    g.add_edge(1, "a", "b", NO_PROPS, None).unwrap();
    g.add_edge(3, "a", "b", NO_PROPS, None).unwrap();
    g.add_edge(2, "b", "c", NO_PROPS, None).unwrap();
    let ab = |t| ("a".to_string(), "b".to_string(), t);
    let cases = [
        (ExplodedEdgeFilter.window(0, 2).is_active(), vec![ab(1)]),
        (ExplodedEdgeFilter.at(3).is_active(), vec![ab(3)]),
    ];
    for (filter, expected) in cases {
        let filtered = g.filter(filter.clone()).unwrap();
        assert_eq!(exploded(&filtered.edges()), expected, "filter {filter}");
        let selected = g.edges().explode().select(filter.clone()).unwrap();
        assert_eq!(exploded(&selected), expected, "select {filter}");
    }
}

/// a→b @1, @3 · b→c @2: a scoped state predicate is judged per exploded edge.
#[test]
fn a_scoped_exploded_state_predicate_is_judged_per_exploded_edge() {
    check_scoped_exploded_activity(Graph::new());
    check_scoped_exploded_activity(PersistentGraph::new());
}

fn check_scoped_exploded_property<G: StaticGraphViewOps + AdditionOps>(
    g: G,
    cases: &[((i64, i64), Vec<i64>)],
) {
    for t in [1i64, 3, 5, 7] {
        g.add_edge(t, "a", "b", [("w", t)], None).unwrap();
    }
    for ((start, end), times) in cases {
        let filter = ExplodedEdgeFilter
            .window(*start, *end)
            .property("w")
            .gt(0i64);
        let expected = times
            .iter()
            .map(|t| ("a".to_string(), "b".to_string(), *t))
            .collect::<Vec<_>>();
        let filtered = g.filter(filter.clone()).unwrap();
        assert_eq!(exploded(&filtered.edges()), expected, "filter {filter}");
        let selected = g.edges().explode().select(filter.clone()).unwrap();
        assert_eq!(exploded(&selected), expected, "select {filter}");
    }
}

/// ```text
/// time          1    2    3    4    5    6    7
/// a→b           ●         ●         ●         ●      w = the update's time
/// window(2,3)        [===)
/// window(3,6)             [============)
/// ```
/// A scoped property predicate reads an exploded edge only where the
/// edge holds in the scope's window: on an event graph that is the updates
/// in the window; a persistent window also carries in the update @1.
#[test]
fn a_scoped_exploded_property_predicate_is_judged_per_exploded_edge() {
    check_scoped_exploded_property(Graph::new(), &[((2, 3), vec![]), ((3, 6), vec![3, 5])]);
    check_scoped_exploded_property(
        PersistentGraph::new(),
        &[((2, 3), vec![1]), ((3, 6), vec![3, 5])],
    );
}

/// ```text
/// time          1    2    3    4    5    6    7    8    9   10
/// a→b           ●+                  ●-        ●+
/// window(6,10)                           [===================)
/// ```
/// a→b added @1, deleted @5, added again @7.
fn added_deleted_readded<G: StaticGraphViewOps + AdditionOps + DeletionOps>(g: G) -> G {
    g.add_edge(1, "a", "b", [("w", 1i64)], None).unwrap();
    g.delete_edge(5, "a", "b", None).unwrap();
    g.add_edge(7, "a", "b", [("w", 1i64)], None).unwrap();
    g
}

/// On an event graph each exploded edge is an addition and none of them
/// is itself deleted, so `is_deleted()` keeps none, though the edge as a whole
/// has a deletion.
#[test]
fn exploded_is_deleted_is_judged_per_exploded_edge() {
    let g = added_deleted_readded(Graph::new());
    assert!(g.edge("a", "b").unwrap().is_deleted());
    let none: Vec<(String, String, i64)> = vec![];
    let filter = ExplodedEdgeFilter.is_deleted();
    let filtered = g.filter(filter.clone()).unwrap();
    assert_eq!(exploded(&filtered.edges()), none);
    let selected = g.edges().explode().select(filter).unwrap();
    assert_eq!(exploded(&selected), none);
}

/// On a persistent graph `window(6, 10).is_valid()` keeps the
/// addition @7, valid in the window, and not the addition @1, whose edge was
/// deleted @5.
#[test]
fn exploded_is_valid_in_a_window_is_judged_per_exploded_edge() {
    let g = added_deleted_readded(PersistentGraph::new());
    let ab7 = vec![("a".to_string(), "b".to_string(), 7)];
    let filter = ExplodedEdgeFilter.window(6, 10).is_valid();
    let filtered = g.filter(filter.clone()).unwrap();
    assert_eq!(exploded(&filtered.edges()), ab7);
    let selected = g.edges().explode().select(filter).unwrap();
    assert_eq!(exploded(&selected), ab7);
}

/// Every node term reads the same on an edge's endpoint as on the node: an
/// edge passes `src().term` when its source passes `term`, and `dst()` when
/// its destination does, inside the same views, on both graph kinds.
#[test]
fn an_endpoint_takes_every_node_term() {
    let cases: Vec<(&str, Expr<NodeLeaf>, Expr<EdgeLeaf>, Expr<EdgeLeaf>)> = vec![
        (
            "degree",
            NodeFilter.degree().gt(1usize),
            EdgeFilter::src().degree().gt(1usize),
            EdgeFilter::dst().degree().gt(1usize),
        ),
        (
            "in_degree",
            NodeFilter.in_degree().ge(1usize),
            EdgeFilter::src().in_degree().ge(1usize),
            EdgeFilter::dst().in_degree().ge(1usize),
        ),
        (
            "out_degree",
            NodeFilter.out_degree().ge(1usize),
            EdgeFilter::src().out_degree().ge(1usize),
            EdgeFilter::dst().out_degree().ge(1usize),
        ),
        (
            "is_active",
            NodeFilter.window(5, 10).is_active(),
            EdgeFilter.window(5, 10).src().is_active(),
            EdgeFilter.window(5, 10).dst().is_active(),
        ),
        (
            "exists",
            NodeFilter.window(0, 2).exists(),
            EdgeFilter.window(0, 2).src().exists(),
            EdgeFilter.window(0, 2).dst().exists(),
        ),
    ];
    for (kind, g) in [
        ("event", graph().into_dynamic()),
        ("persistent", graph().persistent_graph().into_dynamic()),
    ] {
        for (term, node, src, dst) in &cases {
            let passing: Vec<String> = g.nodes().select(node.clone()).unwrap().name().collect();
            let ends = |selected: Edges<'_, DynamicGraph>| -> Vec<(String, String)> {
                let mut ends: Vec<_> = selected
                    .iter()
                    .map(|e| (e.src().name(), e.dst().name()))
                    .collect();
                ends.sort();
                ends
            };
            let every = ends(g.edges());
            let by_src: Vec<_> = every
                .iter()
                .filter(|(s, _)| passing.contains(s))
                .cloned()
                .collect();
            let by_dst: Vec<_> = every
                .iter()
                .filter(|(_, d)| passing.contains(d))
                .cloned()
                .collect();
            assert_eq!(
                ends(g.edges().select(src.clone()).unwrap()),
                by_src,
                "{kind} src {term}"
            );
            assert_eq!(
                ends(g.edges().select(dst.clone()).unwrap()),
                by_dst,
                "{kind} dst {term}"
            );
        }
    }
}
