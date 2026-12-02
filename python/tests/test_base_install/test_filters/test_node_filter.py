from raphtory import Graph, filter
from filters_setup import (
    create_test_graph,
    degree_graph_with_add_node_and_add_edge,
    init_graph,
    init_graph2,
)
from utils import with_variants
import pytest
import re


def sort_vids(vids):
    return sorted(list(vids))


def candidates_with_history_after_filtering(graph, candidate_nodes):
    subgraph = graph.subgraph(candidate_nodes)
    return sort_vids([n.id for n in subgraph.nodes if len(n.history.collect()) > 0])


def assert_filter(graph, filter_expr, metric, manual_expr, context):
    def metric_value(node):
        if metric == "both":
            return node.degree()
        if metric == "in":
            return node.in_degree()
        if metric == "out":
            return node.out_degree()
        raise ValueError(f"Unknown metric '{metric}' in {context}")

    expected_select_nodes = [n.id for n in graph.nodes if manual_expr(metric_value(n))]
    expected_select_nodes = sort_vids(expected_select_nodes)

    expected_filter_nodes = candidates_with_history_after_filtering(
        graph, expected_select_nodes
    )

    filtered_event_nodes = sort_vids(graph.filter(filter_expr).nodes.id)
    assert (
        filtered_event_nodes == expected_filter_nodes
    ), f"{context} failed for event graph"

    selected_event_nodes = sort_vids(graph.nodes[filter_expr].id)
    assert (
        selected_event_nodes == expected_select_nodes
    ), f"{context} failed for event graph select"

    persistent_graph = graph.persistent_graph()

    filtered_persistent_nodes = sort_vids(persistent_graph.filter(filter_expr).nodes.id)
    assert (
        filtered_persistent_nodes == expected_filter_nodes
    ), f"{context} failed for persistent graph"

    selected_persistent_nodes = sort_vids(persistent_graph.nodes[filter_expr].id)
    assert (
        selected_persistent_nodes == expected_select_nodes
    ), f"{context} failed for persistent graph select"


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_both_direction_comparison(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        filter.Node.degree() < value,
        "both",
        lambda d: d < value,
        f"BOTH < {value}",
    )
    assert_filter(
        graph,
        filter.Node.degree() <= value,
        "both",
        lambda d: d <= value,
        f"BOTH <= {value}",
    )
    assert_filter(
        graph,
        filter.Node.degree() == value,
        "both",
        lambda d: d == value,
        f"BOTH == {value}",
    )
    assert_filter(
        graph,
        filter.Node.degree() != value,
        "both",
        lambda d: d != value,
        f"BOTH != {value}",
    )
    assert_filter(
        graph,
        filter.Node.degree() >= value,
        "both",
        lambda d: d >= value,
        f"BOTH >= {value}",
    )
    assert_filter(
        graph,
        filter.Node.degree() > value,
        "both",
        lambda d: d > value,
        f"BOTH > {value}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_with_float_constants(value):
    # A float constant is compared as written: a whole float names that number,
    # a fraction is never rounded to the degree's type.
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    whole = float(value)
    half = value + 0.5
    for expr, expected, context in [
        (filter.Node.degree() == whole, lambda d: d == value, "== whole"),
        (filter.Node.degree() >= whole, lambda d: d >= value, ">= whole"),
        (filter.Node.degree() < half, lambda d: d <= value, "< half"),
        (filter.Node.degree() <= half, lambda d: d <= value, "<= half"),
        (filter.Node.degree() == half, lambda d: False, "== half"),
        (filter.Node.degree() != half, lambda d: True, "!= half"),
        (filter.Node.degree() >= half, lambda d: d > value, ">= half"),
        (filter.Node.degree() > half, lambda d: d > value, "> half"),
        (filter.Node.degree().is_in([half, whole]), lambda d: d == value, "is_in"),
        (
            filter.Node.degree().is_not_in([half, whole]),
            lambda d: d != value,
            "is_not_in",
        ),
        # A fraction on its own: no degree equals it, so nothing is in the set and
        # everything is out of it. A member rounded to the degree's type would fail here.
        (filter.Node.degree().is_in([half]), lambda d: False, "is_in half"),
        (filter.Node.degree().is_not_in([half]), lambda d: True, "is_not_in half"),
    ]:
        assert_filter(graph, expr, "both", expected, context)


def test_degree_filter_refuses_string_constants():
    # A string never compares with a degree, even one that spells a number, alone
    # or as a member of a set.
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    for op in ("__eq__", "__ne__", "__lt__", "__le__", "__gt__", "__ge__"):
        with pytest.raises(TypeError, match="of type Str cannot be compared with U64"):
            getattr(filter.Node.degree(), op)("3")
    for members in (["3", 4], ["3", "4"]):
        for expr in (
            filter.Node.degree().is_in(members),
            filter.Node.degree().is_not_in(members),
            ~filter.Node.degree().is_in(members),
        ):
            with pytest.raises(
                Exception, match="value 3 of type Str cannot be compared with U64"
            ):
                graph.filter(expr)


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_in_direction_comparison(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        filter.Node.in_degree() < value,
        "in",
        lambda d: d < value,
        f"IN < {value}",
    )
    assert_filter(
        graph,
        filter.Node.in_degree() <= value,
        "in",
        lambda d: d <= value,
        f"IN <= {value}",
    )
    assert_filter(
        graph,
        filter.Node.in_degree() == value,
        "in",
        lambda d: d == value,
        f"IN == {value}",
    )
    assert_filter(
        graph,
        filter.Node.in_degree() != value,
        "in",
        lambda d: d != value,
        f"IN != {value}",
    )
    assert_filter(
        graph,
        filter.Node.in_degree() >= value,
        "in",
        lambda d: d >= value,
        f"IN >= {value}",
    )
    assert_filter(
        graph,
        filter.Node.in_degree() > value,
        "in",
        lambda d: d > value,
        f"IN > {value}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_out_direction_comparison(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        filter.Node.out_degree() < value,
        "out",
        lambda d: d < value,
        f"OUT < {value}",
    )
    assert_filter(
        graph,
        filter.Node.out_degree() <= value,
        "out",
        lambda d: d <= value,
        f"OUT <= {value}",
    )
    assert_filter(
        graph,
        filter.Node.out_degree() == value,
        "out",
        lambda d: d == value,
        f"OUT == {value}",
    )
    assert_filter(
        graph,
        filter.Node.out_degree() != value,
        "out",
        lambda d: d != value,
        f"OUT != {value}",
    )
    assert_filter(
        graph,
        filter.Node.out_degree() >= value,
        "out",
        lambda d: d >= value,
        f"OUT >= {value}",
    )
    assert_filter(
        graph,
        filter.Node.out_degree() > value,
        "out",
        lambda d: d > value,
        f"OUT > {value}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_and(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        (filter.Node.degree() > value) & (filter.Node.degree() < value + 5),
        "both",
        lambda d: d > value and d < (value + 5),
        f"BOTH > {value} AND BOTH < {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.in_degree() > value) & (filter.Node.in_degree() < value + 5),
        "in",
        lambda d: d > value and d < (value + 5),
        f"IN > {value} AND IN < {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.out_degree() > value) & (filter.Node.out_degree() < value + 5),
        "out",
        lambda d: d > value and d < (value + 5),
        f"OUT > {value} AND OUT < {value + 5}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_or(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        (filter.Node.degree() < value) | (filter.Node.degree() > value + 5),
        "both",
        lambda d: d < value or d > (value + 5),
        f"BOTH < {value} OR BOTH > {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.in_degree() < value) | (filter.Node.in_degree() > value + 5),
        "in",
        lambda d: d < value or d > (value + 5),
        f"IN < {value} OR IN > {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.out_degree() < value) | (filter.Node.out_degree() > value + 5),
        "out",
        lambda d: d < value or d > (value + 5),
        f"OUT < {value} OR OUT > {value + 5}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_not(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())

    assert_filter(
        graph,
        (filter.Node.degree() < value) | (~(filter.Node.degree() > value + 5)),
        "both",
        lambda d: d < value or d <= (value + 5),
        f"BOTH < {value} OR BOTH > {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.in_degree() < value) | (~(filter.Node.in_degree() > value + 5)),
        "in",
        lambda d: d < value or d <= (value + 5),
        f"IN < {value} OR IN > {value + 5}",
    )
    assert_filter(
        graph,
        (filter.Node.out_degree() < value) | (~(filter.Node.out_degree() > value + 5)),
        "out",
        lambda d: d < value or d <= (value + 5),
        f"OUT < {value} OR OUT > {value + 5}",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_is_in(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    set_values = [value, value + 1]

    assert_filter(
        graph,
        filter.Node.degree().is_in(set_values),
        "both",
        lambda d: d in set_values,
        f"BOTH is_in({value}, {value + 1})",
    )
    assert_filter(
        graph,
        filter.Node.in_degree().is_in(set_values),
        "in",
        lambda d: d in set_values,
        f"IN is_in({value}, {value + 1})",
    )
    assert_filter(
        graph,
        filter.Node.out_degree().is_in(set_values),
        "out",
        lambda d: d in set_values,
        f"OUT is_in({value}, {value + 1})",
    )


@pytest.mark.parametrize("value", range(0, 15))
def test_degree_filter_is_not_in(value):
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    set_values = [value, value + 1]

    assert_filter(
        graph,
        filter.Node.degree().is_not_in(set_values),
        "both",
        lambda d: d not in set_values,
        f"BOTH is_not_in({value}, {value + 1})",
    )
    assert_filter(
        graph,
        filter.Node.in_degree().is_not_in(set_values),
        "in",
        lambda d: d not in set_values,
        f"IN is_not_in({value}, {value + 1})",
    )
    assert_filter(
        graph,
        filter.Node.out_degree().is_not_in(set_values),
        "out",
        lambda d: d not in set_values,
        f"OUT is_not_in({value}, {value + 1})",
    )


def test_degree_filter_with_invalid_expressions():
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    invalid_filters = [
        lambda: filter.Node.degree().is_none(),
        lambda: filter.Node.degree().is_some(),
        lambda: filter.Node.degree().starts_with("1"),
        lambda: filter.Node.degree().ends_with("1"),
        lambda: filter.Node.degree().contains("1"),
        lambda: filter.Node.degree().not_contains("1"),
        lambda: filter.Node.degree().fuzzy_search("1", 1, False),
        lambda: filter.Node.in_degree().is_none(),
        lambda: filter.Node.in_degree().is_some(),
        lambda: filter.Node.in_degree().starts_with("1"),
        lambda: filter.Node.in_degree().ends_with("1"),
        lambda: filter.Node.in_degree().contains("1"),
        lambda: filter.Node.in_degree().not_contains("1"),
        lambda: filter.Node.in_degree().fuzzy_search("1", 1, False),
        lambda: filter.Node.out_degree().is_none(),
        lambda: filter.Node.out_degree().is_some(),
        lambda: filter.Node.out_degree().starts_with("1"),
        lambda: filter.Node.out_degree().ends_with("1"),
        lambda: filter.Node.out_degree().contains("1"),
        lambda: filter.Node.out_degree().not_contains("1"),
        lambda: filter.Node.out_degree().fuzzy_search("1", 1, False),
        lambda: (filter.Node.degree() == 1).any(),
        lambda: (filter.Node.degree() == 1).all(),
        lambda: filter.Node.degree().len() > 0,
        lambda: filter.Node.degree().sum() == 1,
        lambda: filter.Node.degree().avg() == 1,
        lambda: filter.Node.degree().min() == 1,
        lambda: filter.Node.degree().max() == 1,
        lambda: filter.Node.degree().first() == 1,
        lambda: filter.Node.degree().last() == 1,
        lambda: (filter.Node.in_degree() == 1).any(),
        lambda: (filter.Node.in_degree() == 1).all(),
        lambda: filter.Node.in_degree().len() > 0,
        lambda: filter.Node.in_degree().sum() == 1,
        lambda: filter.Node.in_degree().avg() == 1,
        lambda: filter.Node.in_degree().min() == 1,
        lambda: filter.Node.in_degree().max() == 1,
        lambda: filter.Node.in_degree().first() == 1,
        lambda: filter.Node.in_degree().last() == 1,
        lambda: (filter.Node.out_degree() == 1).any(),
        lambda: (filter.Node.out_degree() == 1).all(),
        lambda: filter.Node.out_degree().len() > 0,
        lambda: filter.Node.out_degree().sum() == 1,
        lambda: filter.Node.out_degree().avg() == 1,
        lambda: filter.Node.out_degree().min() == 1,
        lambda: filter.Node.out_degree().max() == 1,
        lambda: filter.Node.out_degree().first() == 1,
        lambda: filter.Node.out_degree().last() == 1,
    ]

    for make_filter in invalid_filters:
        with pytest.raises(
            Exception, match=r"Invalid filter|not comparable|always has a value"
        ):
            graph.filter(make_filter()).nodes.id


def test_a_presence_test_on_an_id_or_a_name_is_refused():
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    refused = [
        lambda: filter.Node.id().is_none(),
        lambda: filter.Node.name().is_some(),
        lambda: filter.Edge.src().name().is_none(),
        lambda: filter.Edge.dst().id().is_some(),
    ]
    for make_filter in refused:
        with pytest.raises(Exception, match="always has a value"):
            graph.filter(make_filter())
    graph.filter(filter.Node.node_type().is_none())
    graph.filter(filter.Edge.src().node_type().is_none())


@pytest.mark.parametrize("value_a", ["a", "foo"])
def test_degree_filter_with_invalid_string_values(value_a):
    graph = degree_graph_with_add_node_and_add_edge(Graph())
    invalid_filters = [
        lambda: filter.Node.degree() < value_a,
        lambda: filter.Node.degree() <= value_a,
        lambda: filter.Node.degree() == value_a,
        lambda: filter.Node.degree() != value_a,
        lambda: filter.Node.degree() >= value_a,
        lambda: filter.Node.degree() > value_a,
        lambda: filter.Node.in_degree() < value_a,
        lambda: filter.Node.in_degree() <= value_a,
        lambda: filter.Node.in_degree() == value_a,
        lambda: filter.Node.in_degree() != value_a,
        lambda: filter.Node.in_degree() >= value_a,
        lambda: filter.Node.in_degree() > value_a,
        lambda: filter.Node.out_degree() < value_a,
        lambda: filter.Node.out_degree() <= value_a,
        lambda: filter.Node.out_degree() == value_a,
        lambda: filter.Node.out_degree() != value_a,
        lambda: filter.Node.out_degree() >= value_a,
        lambda: filter.Node.out_degree() > value_a,
    ]

    for make_filter in invalid_filters:
        # Mistyped constants fail at the comparison when the expression type is
        # statically known, and at filter() otherwise.
        with pytest.raises(Exception, match=r"Invalid filter|not comparable"):
            graph.filter(make_filter()).nodes.id


@with_variants(init_graph)
def test_filter_nodes_for_node_name_eq():
    def check(graph):
        filter_expr = filter.Node.name() == "3"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["3"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_name_ne():
    def check(graph):
        filter_expr = filter.Node.name() != "2"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_name_in():
    def check(graph):
        filter_expr = filter.Node.name().is_in(["1"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1"]
        assert result_ids == expected_ids

        filter_expr = filter.Node.name().is_in(["2", "3"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["2", "3"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_name_not_in():
    def check(graph):
        filter_expr = filter.Node.name().is_not_in(["1"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["2", "3", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_eq():
    def check(graph):
        filter_expr = filter.Node.node_type() == "fire_nation"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

    return check


def test_node_type_comparison_to_a_non_string_type_is_a_python_error():
    """`node_type() == 5` never becomes an expression.

    The comparison itself raises, rather than falling back to Python's default
    `==` and yielding a plain `bool`. That fallback was the dangerous shape: it
    turned a mistyped comparison into a value that is not a filter at all, and
    would silently become a match-everything filter the day a bare `bool` is
    accepted as one. Failing at the comparison also puts the error where the
    mistake is, instead of at some later `filter()` call.
    """
    with pytest.raises(TypeError):
        filter.Node.node_type() == 5
    with pytest.raises(TypeError):
        filter.Node.node_type() != 5
    # A correctly typed comparison still builds an expression.
    assert isinstance(filter.Node.node_type() == "person", filter.Expr)


def test_a_bare_str_is_refused_where_a_list_is_expected():
    """A str is iterable, so it used to be split into its characters:
    `layers("ab")` selected layers `a` and `b` instead of layer `ab`. The
    filter methods now refuse it with the same TypeError the graph-level
    methods raise."""
    g = Graph()
    g.add_edge(1, "x", "y", layer="ab")
    g.add_edge(1, "x", "z", layer="a")
    g.add_edge(1, "y", "z", layer="b")
    with pytest.raises(TypeError) as graph_err:
        g.layers("ab")
    with pytest.raises(TypeError) as filter_err:
        filter.Graph.layers("ab")
    assert str(filter_err.value) == str(graph_err.value)
    with pytest.raises(TypeError):
        filter.Node.property("p").is_in("abc")
    with pytest.raises(TypeError):
        filter.Node.subgraph("ab")
    assert sorted(e.id for e in g.filter(filter.Graph.layers(["ab"])).edges) == [
        ("x", "y")
    ]


@with_variants(init_graph)
def test_filter_nodes_for_node_type_ne():
    def check(graph):
        filter_expr = filter.Node.node_type() != "fire_nation"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        # 4 and the three named nodes have no node type, so a value comparison does not match them.
        expected_ids = ["2"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_in():
    def check(graph):
        filter_expr = filter.Node.node_type().is_in(["fire_nation"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

        filter_expr = filter.Node.node_type().is_in(["fire_nation", "air_nomads"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "2", "3"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_not_in():
    def check(graph):
        filter_expr = filter.Node.node_type().is_not_in(["fire_nation"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        # 4 and the three named nodes have no node type, so a value comparison does not match them.
        expected_ids = ["2"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_starts_with():
    def check(graph):
        filter_expr = filter.Node.node_type().starts_with("fire")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

        filter_expr = filter.Node.node_type().starts_with("Liar")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = []
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_ends_with():
    def check(graph):
        filter_expr = filter.Node.node_type().ends_with("tion")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

        filter_expr = filter.Node.node_type().ends_with("station")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = []
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_contains():
    def check(graph):
        filter_expr = filter.Node.node_type().contains("fire")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_node_type_not_contains():
    def check(graph):
        filter_expr = filter.Node.node_type().not_contains("fire")
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        # 4 and the three named nodes have no node type, so a value comparison does not match them.
        expected_ids = ["2"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_fuzzy_search():
    def check(graph):
        filter_expr = filter.Node.node_type().fuzzy_search("fire", 2, True)
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "3"]
        assert result_ids == expected_ids

        filter_expr = filter.Node.node_type().fuzzy_search("fire", 2, False)
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = []
        assert result_ids == expected_ids

        filter_expr = filter.Node.node_type().fuzzy_search("air_noma", 2, False)
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["2"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_for_not_node_type():
    def check(graph):
        filter_expr = filter.Node.node_type().is_not_in(["fire_nation"])
        result_ids = sorted(graph.filter(~filter_expr).nodes.id)
        # The untyped nodes fail `is_not_in`, so its negation keeps them.
        expected_ids = ["1", "3", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_with_str_ids_for_node_id_eq():
    def check(graph):
        filter_expr = filter.Node.id() == "3"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["3"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph2)
def test_filter_nodes_with_num_ids_for_node_id_eq():
    def check(graph):
        filter_expr = filter.Node.id() == 3
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = [3]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_with_str_ids_for_node_id_ne():
    def check(graph):
        filter_expr = filter.Node.id() != "3"
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1", "2", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph2)
def test_filter_nodes_with_num_ids_for_node_id_ne():
    def check(graph):
        filter_expr = filter.Node.id() != 3
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = [1, 2, 4]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_with_str_ids_for_node_id_is_in():
    def check(graph):
        filter_expr = filter.Node.id().is_in(["1"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["1"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph2)
def test_filter_nodes_with_num_ids_for_node_id_is_in():
    def check(graph):
        filter_expr = filter.Node.id().is_in([1])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = [1]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_with_str_ids_for_node_id_is_not_in():
    def check(graph):
        filter_expr = filter.Node.id().is_not_in(["1"])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = ["2", "3", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph2)
def test_filter_nodes_with_num_ids_for_node_id_is_not_in():
    def check(graph):
        filter_expr = filter.Node.id().is_not_in([1])
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = [2, 3, 4]
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_with_str_ids_error():
    def check(graph):
        filter_expr = filter.Node.id() == 3
        with pytest.raises(
            Exception,
            match=r"Invalid filter: value 3 of type I64 cannot be compared with Str",
        ):
            graph.filter(filter_expr).nodes.id

    return check


@with_variants(init_graph2)
def test_filter_nodes_with_num_ids_error():
    def check(graph):
        filter_expr = filter.Node.id() == "3"
        with pytest.raises(
            Exception,
            match=r"value 3 of type Str cannot be compared with U64",
        ):
            graph.filter(filter_expr).nodes.id

    return check


@with_variants(init_graph)
def test_filter_nodes_is_active():
    def check(graph):
        filter_expr = filter.Node.is_active()
        result_ids = sorted(graph.window(1, 4).filter(filter_expr).nodes.id)
        expected_ids = sorted(["1", "2", "3", "4"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_select_nodes_is_active():
    def check(graph):
        filter_expr = filter.Node.is_active()
        result_ids = sorted(graph.window(1, 4).nodes[filter_expr].id)
        expected_ids = sorted(["1", "2", "3", "4"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_windowed_is_active():
    def check(graph):
        filter_expr = filter.Node.window(1, 2).is_active()
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = sorted(["1", "2"])
        assert result_ids == expected_ids

    return check


def init_early_and_late(graph):
    # early ●@1 · late ●@7 (type "kind")
    graph.add_node(1, "early")
    graph.add_node(7, "late", node_type="kind")
    return graph


@with_variants(init_early_and_late)
def test_views_do_not_affect_field_terms():
    # A name, id or node type has no time axis, so a view written on the term
    # is kept for display and ignored when the filter runs: "late" is found
    # through a window it is not active in, and "early" has no type.
    def check(graph):
        window = filter.Node.window(0, 5)
        cases = [
            (window.name() == "late", ["late"]),
            (window.name() == "early", ["early"]),
            (window.id() == "late", ["late"]),
            (window.node_type() == "kind", ["late"]),
            (window.node_type().is_none(), ["early"]),
            (filter.Node.name() == "late", ["late"]),
        ]
        for filter_expr, expected_ids in cases:
            assert sorted(graph.filter(filter_expr).nodes.id) == expected_ids
            assert sorted(graph.nodes[filter_expr].id) == expected_ids

    return check


@with_variants(create_test_graph)
def test_filter_nodes_windowed_is_active_not():
    def check(graph):
        filter_expr = filter.Node.window(1, 2).is_active()
        result_ids = sorted(graph.filter(~filter_expr).nodes.id)
        expected_ids = sorted([])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_latest_is_active():
    def check(graph):
        filter_expr = filter.Node.latest().is_active()
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = sorted(["1", "4", "David Gilmour", "Jimmy Page", "John Mayer"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_select_nodes_latest_is_active():
    def check(graph):
        filter_expr = filter.Node.latest().is_active()
        result_ids = sorted(graph.nodes[filter_expr].id)
        expected_ids = sorted(["1", "4", "David Gilmour", "Jimmy Page", "John Mayer"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph, variants=["graph"])
def test_filter_nodes_snapshot_latest_is_active():
    def check(graph):
        filter_expr = filter.Node.snapshot_latest().is_active()
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = sorted(
            ["1", "2", "3", "4", "David Gilmour", "Jimmy Page", "John Mayer"]
        )
        assert result_ids == expected_ids

    return check


@with_variants(init_graph, variants=["persistent_graph"])
def test_filter_nodes_snapshot_latest_is_active_persistent():
    def check(graph):
        filter_expr = filter.Node.snapshot_latest().is_active()
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = sorted(["1", "4", "David Gilmour", "Jimmy Page", "John Mayer"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_filter_nodes_at_is_active():
    def check(graph):
        filter_expr = filter.Node.at(2).is_active()
        result_ids = sorted(graph.filter(filter_expr).nodes.id)
        expected_ids = sorted(["1", "2", "3"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph)
def test_select_nodes_at_is_active():
    def check(graph):
        filter_expr = filter.Node.at(2).is_active()
        result_ids = sorted(graph.nodes[filter_expr].id)
        expected_ids = sorted(["1", "2", "3"])
        assert result_ids == expected_ids

    return check


@with_variants(init_graph2)
def test_filter_nodes_neighbours():
    def check(graph):
        filter_expr = filter.Graph.window(1, 5)
        result_ids = sorted(graph.node(1).neighbours[filter_expr].id)
        expected_ids = [2, 3]
        assert result_ids == expected_ids

    return check


def test_filter_nodes_by_column():
    from raphtory import Graph
    from raphtory.algorithms import alternating_mask

    graph = Graph()
    graph.add_node(1, 1, {})
    graph.add_node(1, 2, {})
    graph.add_node(1, 3, {})
    graph.add_node(1, 4, {})
    graph.add_node(1, 5, {})

    expected = {i: {"bool_col": v % 2 != 0} for (v, i) in enumerate(graph.nodes.id)}
    actual = alternating_mask(graph)
    assert actual == expected

    filter_expr = filter.Node.by_state_column(actual, "bool_col")
    result_ids = sorted(graph.filter(filter_expr).nodes.id)
    expected_ids = sorted(i for i, v in expected.items() if v["bool_col"])
    assert result_ids == expected_ids

    result_ids = sorted(graph.nodes[filter_expr].id)
    assert result_ids == expected_ids


def test_filter_nodes_for_node_name_all_is_invalid():
    # A name is a single string, so comparing it gives one boolean answer and
    # all() is refused where it is written, before any graph is involved.
    msg = (
        "Invalid filter: any()/all() need one boolean answer per element, which "
        "comparing a list or temporal property gives; this expression gives a "
        "single boolean answer, so drop the any()/all()"
    )
    with pytest.raises(TypeError, match="^" + re.escape(msg) + "$"):
        (filter.Node.name() == "N1").all()
    with pytest.raises(TypeError, match="^" + re.escape(msg) + "$"):
        (filter.Node.name() == "N1").any()


def test_a_string_operator_on_a_degree_is_refused_where_written():
    # A degree is a number, known before any graph, so a string operator on it
    # is refused at the operator, whatever the operand.
    msg = (
        "Invalid filter: string operator requires a Str property, but the "
        "property type is U64"
    )
    degree = filter.Node.degree()
    with pytest.raises(TypeError, match="^" + re.escape(msg) + "$"):
        degree.contains("x")


def test_an_ordering_against_a_map_is_refused_where_written():
    # The property's type is not known before a graph, but no type orders
    # against a map, so the refusal does not wait for `filter()`.
    with pytest.raises(
        TypeError,
        match=re.escape("Invalid filter: operator > is not valid for map properties"),
    ):
        filter.Node.property("p") > {"k": 1}
    # a value some type could order defers to filter time
    filter.Node.property("p") > 5
    filter.Node.property("p") > True
    filter.Node.property("p") == {"k": 1}


def test_a_test_is_one_boolean_before_any_graph():
    # A presence test, a combination and a string or membership test of a
    # name each give one boolean answer, known where they are written, so a
    # qualifier or a mistyped constant after one is refused there.
    msg = (
        "Invalid filter: any()/all() need one boolean answer per element, which "
        "comparing a list or temporal property gives; this expression gives a "
        "single boolean answer, so drop the any()/all()"
    )
    name_is_n1 = filter.Node.name() == "N1"
    for expr in (
        filter.Node.property("p").is_some(),
        filter.Node.property("p").is_none(),
        filter.Node.name().starts_with("N"),
        filter.Node.name().is_in(["N1"]),
        ~name_is_n1,
        name_is_n1 & (filter.Node.degree() > 1),
        name_is_n1 | (filter.Node.degree() > 1),
    ):
        with pytest.raises(TypeError, match="^" + re.escape(msg) + "$"):
            expr.any()
    with pytest.raises(
        TypeError,
        match="^"
        + re.escape("Invalid filter: value 1 of type I64 cannot be compared with Bool")
        + "$",
    ):
        filter.Node.property("p").is_some() == 1
    # An endpoint term has the type of the node expression it reads.
    with pytest.raises(
        TypeError,
        match="^"
        + re.escape("Invalid filter: value 3 of type I64 cannot be compared with Str")
        + "$",
    ):
        filter.Edge.src().name() == 3
    # A history is a list whose element type only the graph knows, so these
    # wait for the graph: either may be an element-wise comparison.
    filter.Node.property("p").temporal() > 1
    filter.Node.property("p").temporal() == [1, 2]


@with_variants(init_graph)
def test_filter_nodes_for_node_name_len_is_invalid():
    def check(graph):
        filter_expr = filter.Node.name().len() == 1
        with pytest.raises(
            Exception,
            match=r"len\(\) is not valid on a scalar expression of type Str",
        ):
            graph.filter(filter_expr).nodes.id

    return check


def test_a_node_window_bound_keeps_its_event_id():
    """A window bound given as (time, event id) cuts between two
    events at the same time, as `graph.window` does.

    time (t, event id)   (0,0)  (1,0)  (1,3)  (1,5)  (2,0)
    a p=1                        ●
    b p=1                                      ●
    window((1,3),(2,0))                 [===========)
    window((0,0),(1,3))  [==================)
    """
    g = Graph()
    g.add_node(1, "a", {"p": 1}, event_id=0)
    g.add_node(1, "b", {"p": 1}, event_id=5)
    for start, end, expected in [((1, 3), (2, 0), ["b"]), ((0, 0), (1, 3), ["a"])]:
        expr = filter.Node.window(start, end).property("p") == 1
        assert sorted(g.filter(expr).nodes.name) == expected
        assert sorted(g.nodes[expr].name) == expected
        assert sorted(g.window(start, end).nodes.name) == expected


def test_name_and_node_type_order_as_strings():
    """`>` on a name or a node type compares strings, so "b" is
    after "a" and "A" is before it."""
    g = Graph()
    g.add_node(1, "b", node_type="t")
    g.add_node(1, "A", node_type="a")
    for expr in [filter.Node.name() > "a", filter.Node.node_type() > "a"]:
        assert sorted(g.filter(expr).nodes.name) == ["b"]
        assert sorted(g.nodes[expr].name) == ["b"]


def test_view_builders_are_exported_from_filter():
    """`raphtory.filter` exports the class each view builder returns."""
    for owner in (filter.Node, filter.Edge, filter.ExplodedEdge, filter.Graph):
        for builder in (
            owner.window(0, 1),
            owner.at(0),
            owner.latest(),
            owner.layers(["L"]),
        ):
            cls = type(builder)
            assert getattr(filter, cls.__name__, None) is cls, cls.__name__
