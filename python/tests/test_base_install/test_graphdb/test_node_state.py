import pytest
from raphtory import Graph, NodeSortBy, filter


def test_degree_window():
    g = Graph()
    g.add_edge(0, 1, 2)
    g.add_edge(1, 1, 3)
    g.add_edge(2, 1, 4)

    assert g.nodes.out_degree() == [3, 0, 0, 0]
    assert g.nodes.before(1).out_degree() == [1, 0, 0, 0]
    assert g.nodes.out_degree()[1] == 3
    assert g.nodes.before(1).out_degree()[1] == 1


def test_degree_layer():
    g = Graph()
    g.add_edge(0, 1, 2, layer="1")
    g.add_edge(0, 1, 3, layer="2")
    g.add_edge(0, 1, 4, layer="2")

    assert g.nodes.out_degree() == [3, 0, 0, 0]
    assert g.nodes.layers(["1"]).out_degree() == [1, 0, 0, 0]
    assert g.nodes.layers(["2"]).out_degree() == [2, 0, 0, 0]


def test_group_by():
    g = Graph()
    g.add_edge(0, 1, 2)
    g.add_edge(0, 2, 3)
    g.add_edge(0, 4, 5)

    groups_from_lazy = g.nodes.out_degree().groups()
    groups_from_eager = g.nodes.out_degree().compute().groups()

    expected = {
        0: [3, 5],
        1: [1, 2, 4],
    }

    assert {v: nodes.id.sorted() for v, nodes in groups_from_lazy} == expected

    assert {v: nodes.id.sorted() for v, nodes in groups_from_eager} == expected

    assert {
        v: graph.nodes.id.sorted() for v, graph in groups_from_lazy.iter_subgraphs()
    } == {0: [], 1: [1, 2]}

    assert len(groups_from_lazy) == len(expected)

    for i, (v, nodes) in enumerate(groups_from_lazy):
        v2, nodes2 = groups_from_lazy[i]
        assert v == v2
        assert nodes.id == nodes2.id


def test_node_states_of_two_graphs_compare_by_node_id():
    g = Graph()
    g.add_edge(1, "a", "b")
    g.add_edge(1, "c", "d")
    h = Graph()
    h.add_edge(1, "d", "c")
    h.add_edge(1, "b", "a")
    i = Graph()
    i.add_edge(1, "a", "b")
    i.add_edge(1, "b", "c")
    i.add_node(1, "d")

    # same names, added in a different order
    assert g.nodes.name == h.nodes.name
    assert g.nodes.name.compute() == h.nodes.name.compute()
    # different graphs over the same four nodes, never a panic
    assert g.nodes.degree() != i.nodes.degree()
    assert i.nodes.degree() != g.nodes.degree()


def test_valid_datetime_states_keep_only_the_nodes_with_a_value():
    g = Graph()
    g.add_node(1, "a")
    g.add_node(2**62, "z")  # outside the datetime range, so its dt is an error

    for state in (g.nodes.earliest_time.dt, g.nodes.latest_time.dt):
        assert list(state.sorted_by_id_valid().nodes().name) == ["a"]
        assert list(state.compute_valid().nodes().name) == ["a"]


def test_groups_come_in_the_order_of_their_first_node():
    g = Graph()
    for src, dst in [("a", "b"), ("a", "c"), ("d", "e"), ("a", "d"), ("f", "a")]:
        g.add_edge(1, src, dst)
    g.add_node(1, "z")
    degree = g.nodes.degree()
    degree_one = [node.name for node, value in degree.items() if value == 1]
    first_seen = list(dict.fromkeys(value for _, value in degree.items()))

    for _ in range(20):
        groups = degree.groups()
        assert [groups.group(i)[0] for i in range(len(groups))] == first_seen
        assert groups.group(first_seen.index(1))[1].name.collect() == degree_one


def test_ordering_ops_leave_missing_values_out():
    g = Graph()
    for time, name in (
        (1, "a"),
        (5, "a"),
        (6, "a"),
        (3, "b"),
        (2, "c"),
        (12, "c"),
        (7, "d"),
    ):
        g.add_node(time, name)
    # the smallest gap between a node's updates; b and d have one update, so no gap
    gaps = g.nodes.history.intervals.min()

    for state in (gaps, gaps.compute()):
        assert state.min() == 1
        assert state.max() == 10
        assert state.median() == 10
        assert state.min_item()[0].name == "a"
        assert state.max_item()[0].name == "c"
        assert state.bottom_k(2).nodes().name.collect() == ["a", "c"]
        assert state.top_k(5).nodes().name.collect() == ["c", "a"]
        # b and d are both missing, so they come last in node order
        ascending = state.sorted().nodes().name.collect()
        assert ascending[:2] == ["a", "c"]
        assert sorted(ascending[2:]) == ["b", "d"]
        descending = state.sorted(reverse=True).nodes().name.collect()
        assert descending[:2] == ["c", "a"]
        assert sorted(descending[2:]) == ["b", "d"]

    no_gaps = g.window(7, 8).nodes.history.intervals.min()
    assert no_gaps.min() is None
    assert no_gaps.min_item() is None
    assert no_gaps.top_k(1).nodes().name.collect() == []


def test_node_type_ordering_leaves_untyped_nodes_out():
    g = Graph()
    g.add_node(1, "x", node_type="person")
    g.add_node(1, "y")

    assert g.nodes.node_type.min() == "person"
    assert g.nodes.node_type.bottom_k(1).nodes().name.collect() == ["x"]


def test_lookup_agrees_with_iteration():
    g = Graph()
    g.add_node(1, "a", node_type="A")
    g.add_node(10, "b", node_type="B")

    in_window = g.nodes.window(0, 5).degree()
    assert dict((node.name, value) for node, value in in_window.items()) == {
        "a": 0,
        "b": 0,
    }
    assert in_window["b"] == 0

    for selected in (g.nodes.type_filter(["A"]), g.nodes[filter.Node.name() == "a"]):
        degree = selected.degree()
        assert len(degree) == 1
        assert degree.get("b") is None


def test_computed_values_stay_with_their_nodes_on_a_sorted_collection():
    g = Graph()
    g.add_edge(1, "a", "b")
    g.add_edge(2, "a", "c")
    g.add_edge(3, "c", "d")
    by_name_reversed = g.nodes.sorted([NodeSortBy.by_name(reverse=True)])

    degree = by_name_reversed.degree().compute()
    arrow_degree = by_name_reversed.degree().arrow_compute()
    earliest = by_name_reversed.earliest_time.dt.compute()
    for node in g.nodes:
        assert degree[node.name] == node.degree()
        assert arrow_degree[node.name] == {"degree": node.degree()}
        assert earliest[node.name] == node.earliest_time.dt


def test_computed_nodes_keep_the_window():
    g = Graph()
    g.add_edge(1, "a", "b")
    g.add_edge(10, "a", "c")
    earliest = g.nodes.window(1, 5).earliest_time.dt

    for computed in (earliest.compute(), earliest.compute_valid()):
        assert computed.nodes().degree()["a"] == 1


def test_arrow_ids_read_back_as_the_node_ids():
    by_name = Graph()
    by_name.add_edge(1, "a", "b")
    by_number = Graph()
    by_number.add_edge(1, 1, 2)

    for g in (by_name, by_number, Graph()):
        ids = g.nodes.id.arrow_compute()
        assert {node.id: row["id"] for node, row in ids.items()} == {
            node.id: node.id for node in g.nodes
        }
        assert [ids.get(node.id)["id"] for node in g.nodes] == list(g.nodes.id)
        repr(ids)


def test_arrow_compute_refuses_values_that_fit_no_schema():
    g = Graph()
    g.add_node(1, 1, properties={"p": {"a": 1}})
    g.add_node(1, 2, properties={"p": {"b": "x"}})

    with pytest.raises(Exception, match="do not fit an arrow schema"):
        g.nodes.properties.get("p").arrow_compute(g, "p")
