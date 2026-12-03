"""Which filters are refused, at every site a filter is applied at.

A filter is built from parts: a test of a node, of an edge or of an update, or a
view of time, of layers or of something else (`PARTS`). `COMBINATIONS` is the
matrix: for every kind of part, alone, negated and in pairs under `&`, `|` and
`~`, it gives the refusal at each site, or none. `NESTED` does the same for
filters nested deeper than a pair. When a refused filter becomes supported, its
row fails and names the filter and the site.

The graph, on both graph kinds:

    time      1     2     3     4     5     6     7     8     9    10    11
    a score  ●10                     ●20                                     type person
    b score              ●30                                                 type person
    c score                                                       ●5         type bot
    e                                            ●                           no type, no properties
    a→b      ●w=1                          ●w=4 work
    b→c                  ●w=7 work                                ●w=2 friends  ✕ work
    c→c                                                ●w=9 friends
    a→d            ●w=3                                                      d exists only through a→d

Node a has the metadata rank=1 and edge a→b the metadata since=1.
"""

from itertools import product

import pytest
from raphtory import filter

from utils import with_variants

Node = filter.Node
Edge = filter.Edge
ExplodedEdge = filter.ExplodedEdge
GraphView = filter.Graph


def build(graph):
    graph.add_node(1, "a", {"score": 10}, node_type="person")
    graph.add_node(5, "a", {"score": 20})
    graph.add_node(3, "b", {"score": 30}, node_type="person")
    graph.add_node(10, "c", {"score": 5}, node_type="bot")
    graph.add_node(7, "e")
    graph.add_edge(1, "a", "b", {"w": 1})
    graph.add_edge(6, "a", "b", {"w": 4}, layer="work")
    graph.add_edge(3, "b", "c", {"w": 7}, layer="work")
    graph.add_edge(10, "b", "c", {"w": 2}, layer="friends")
    graph.add_edge(8, "c", "c", {"w": 9}, layer="friends")
    graph.add_edge(2, "a", "d", {"w": 3})
    graph.delete_edge(11, "b", "c", layer="work")
    graph.node("a").add_metadata({"rank": 1})
    graph.edge("a", "b").add_metadata({"since": 1})
    return graph


# Every test and view a filter can be built from, by kind.
PARTS = {
    "node test": {
        "property": lambda: Node.property("score") > 15,
        "metadata": lambda: Node.metadata("rank") == 1,
        "name": lambda: Node.name() == "a",
        "id": lambda: Node.id() == "a",
        "node_type": lambda: Node.node_type() == "person",
        "degree": lambda: Node.degree() > 1,
        "in_degree": lambda: Node.in_degree() > 1,
        "out_degree": lambda: Node.out_degree() > 1,
        "is_active": lambda: Node.is_active(),
        "windowed property": lambda: Node.window(2, 7).property("score") > 15,
        "windowed exists": lambda: Node.window(2, 7).exists(),
        "layered degree": lambda: Node.layer("work").degree() > 0,
    },
    "edge test": {
        "property": lambda: Edge.property("w") > 3,
        "metadata": lambda: Edge.metadata("since") == 1,
        "src": lambda: Edge.src().name() == "a",
        "dst": lambda: Edge.dst().property("score") > 15,
        "is_active": lambda: Edge.is_active(),
        "is_deleted": lambda: Edge.is_deleted(),
        "is_valid": lambda: Edge.is_valid(),
        "is_self_loop": lambda: Edge.is_self_loop(),
        "windowed property": lambda: Edge.window(2, 7).property("w") > 3,
        "windowed exists": lambda: Edge.window(2, 7).exists(),
    },
    "update test": {
        "property": lambda: ExplodedEdge.property("w") > 3,
        "metadata": lambda: ExplodedEdge.metadata("since") == 1,
        "is_active": lambda: ExplodedEdge.is_active(),
        "is_deleted": lambda: ExplodedEdge.is_deleted(),
        "is_valid": lambda: ExplodedEdge.is_valid(),
        "is_self_loop": lambda: ExplodedEdge.is_self_loop(),
        "windowed exists": lambda: ExplodedEdge.window(0, 5).exists(),
    },
    "time view": {
        "window": lambda: GraphView.window(2, 7),
        "at": lambda: GraphView.at(6),
        "before": lambda: GraphView.before(5),
        "after": lambda: GraphView.after(5),
        "latest": lambda: GraphView.latest(),
        "snapshot_at": lambda: GraphView.snapshot_at(6),
        "snapshot_latest": lambda: GraphView.snapshot_latest(),
        "shrink_start": lambda: GraphView.shrink_start(3),
        "shrink_end": lambda: GraphView.shrink_end(9),
    },
    "layer view": {
        "layer": lambda: GraphView.layer("work"),
        "layers": lambda: GraphView.layers(["work", "friends"]),
        "exclude_layer": lambda: GraphView.exclude_layer("work"),
        "exclude_layers": lambda: GraphView.exclude_layers(["work"]),
        "default_layer": lambda: GraphView.default_layer(),
        "valid_layers": lambda: GraphView.valid_layers(["work", "missing"]),
        "exclude_valid_layers": lambda: GraphView.exclude_valid_layers(
            ["work", "missing"]
        ),
    },
    "other view": {
        "subgraph": lambda: GraphView.subgraph(["a", "b", "c"]),
        "exclude_nodes": lambda: GraphView.exclude_nodes(["d"]),
        "subgraph_node_types": lambda: GraphView.subgraph_node_types(["person"]),
        "valid": lambda: GraphView.valid(),
    },
}

# The sites a filter is applied at. A filter is accepted or refused alike at every
# site of a group: `.filter(f)`, `[f]` on nodes, and `[f]` on edges.
ON_FILTER = {
    "graph.filter": lambda graph, expr: graph.filter(expr),
    "nodes.filter": lambda graph, expr: graph.nodes.filter(expr),
    "node.filter": lambda graph, expr: graph.node("a").filter(expr),
    "neighbours.filter": lambda graph, expr: graph.nodes.neighbours.filter(expr),
    "edges.filter": lambda graph, expr: graph.edges.filter(expr),
    "edge.filter": lambda graph, expr: graph.edge("a", "b").filter(expr),
}
ON_NODES = {
    "nodes[]": lambda graph, expr: graph.nodes[expr],
    "neighbours[]": lambda graph, expr: graph.nodes.neighbours[expr],
    "node.neighbours[]": lambda graph, expr: graph.node("a").neighbours[expr],
}
ON_EDGES = {
    "edges[]": lambda graph, expr: graph.edges[expr],
    "node.edges[]": lambda graph, expr: graph.node("a").edges[expr],
    "nodes.edges[]": lambda graph, expr: graph.nodes.edges[expr],
    "explode[]": lambda graph, expr: graph.edges.explode()[expr],
    "edge.explode[]": lambda graph, expr: graph.edge("a", "b").explode()[expr],
}
SITES = {**ON_FILTER, **ON_NODES, **ON_EDGES}

# The messages a filter is refused with.
NOT_A_NODE_FILTER = "Expression is not a node filter"
VIEW_BESIDE_A_TEST = (
    "a view under `or`, or under `not` of an `and`, combines only with other views"
)
ONLY_TIME_AND_LAYER = "only time and layer views combine under `or` or `not`"
OR_OF_TIME_AND_LAYER = (
    "an `or` of views that restrict both time and layers differently is not one view"
)
NOT_OF_TIME_AND_LAYER = (
    "a `not` of a view that restricts both time and layers is not one view"
)


def refused(on_filter=None, on_nodes=None, on_edges=None, everywhere=None):
    """The refusal at every site, None where the filter is accepted: `on_filter` at
    the sites of `filter()`, `on_nodes` at `nodes[]` and `neighbours[]`, `on_edges`
    at `edges[]` and `explode()[]`."""
    groups = ((ON_FILTER, on_filter), (ON_NODES, on_nodes), (ON_EDGES, on_edges))
    return {site: refusal or everywhere for sites, refusal in groups for site in sites}


ACCEPTED = {site: None for site in SITES}

FORMS = {
    "{a}": lambda a, b: a(),
    "~{a}": lambda a, b: ~a(),
    "{a} & {b}": lambda a, b: a() & b(),
    "{a} | {b}": lambda a, b: a() | b(),
    "~({a} & {b})": lambda a, b: ~(a() & b()),
    "~({a} | {b})": lambda a, b: ~(a() | b()),
}

# Where each form is refused, for each kind of part it is filled with.
COMBINATIONS = {
    ("{a}", "node test"): ACCEPTED,
    ("{a}", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a}", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a}", "time view"): ACCEPTED,
    ("{a}", "layer view"): ACCEPTED,
    ("{a}", "other view"): ACCEPTED,
    ("~{a}", "node test"): ACCEPTED,
    ("~{a}", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~{a}", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~{a}", "time view"): ACCEPTED,
    ("~{a}", "layer view"): ACCEPTED,
    ("~{a}", "other view"): refused(everywhere=ONLY_TIME_AND_LAYER),
    ("{a} & {b}", "node test", "node test"): ACCEPTED,
    ("{a} & {b}", "node test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "node test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "node test", "time view"): ACCEPTED,
    ("{a} & {b}", "node test", "layer view"): ACCEPTED,
    ("{a} & {b}", "node test", "other view"): ACCEPTED,
    ("{a} & {b}", "edge test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "edge test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "edge test", "time view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "edge test", "layer view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "edge test", "other view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "update test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "update test", "time view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "update test", "layer view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "update test", "other view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} & {b}", "time view", "time view"): ACCEPTED,
    ("{a} & {b}", "time view", "layer view"): ACCEPTED,
    ("{a} & {b}", "time view", "other view"): ACCEPTED,
    ("{a} & {b}", "layer view", "layer view"): ACCEPTED,
    ("{a} & {b}", "layer view", "other view"): ACCEPTED,
    ("{a} & {b}", "other view", "other view"): ACCEPTED,
    ("{a} | {b}", "node test", "node test"): ACCEPTED,
    ("{a} | {b}", "node test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} | {b}", "node test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} | {b}", "node test", "time view"): refused(on_filter=VIEW_BESIDE_A_TEST),
    ("{a} | {b}", "node test", "layer view"): refused(on_filter=VIEW_BESIDE_A_TEST),
    ("{a} | {b}", "node test", "other view"): refused(on_filter=VIEW_BESIDE_A_TEST),
    ("{a} | {b}", "edge test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} | {b}", "edge test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} | {b}", "edge test", "time view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "edge test", "layer view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "edge test", "other view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "update test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("{a} | {b}", "update test", "time view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "update test", "layer view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "update test", "other view"): refused(
        on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER
    ),
    ("{a} | {b}", "time view", "time view"): ACCEPTED,
    ("{a} | {b}", "time view", "layer view"): refused(on_filter=OR_OF_TIME_AND_LAYER),
    ("{a} | {b}", "time view", "other view"): refused(on_filter=ONLY_TIME_AND_LAYER),
    ("{a} | {b}", "layer view", "layer view"): ACCEPTED,
    ("{a} | {b}", "layer view", "other view"): refused(on_filter=ONLY_TIME_AND_LAYER),
    ("{a} | {b}", "other view", "other view"): refused(on_filter=ONLY_TIME_AND_LAYER),
    ("~({a} & {b})", "node test", "node test"): ACCEPTED,
    ("~({a} & {b})", "node test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} & {b})", "node test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} & {b})", "node test", "time view"): refused(everywhere=VIEW_BESIDE_A_TEST),
    ("~({a} & {b})", "node test", "layer view"): refused(everywhere=VIEW_BESIDE_A_TEST),
    ("~({a} & {b})", "node test", "other view"): refused(everywhere=VIEW_BESIDE_A_TEST),
    ("~({a} & {b})", "edge test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} & {b})", "edge test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} & {b})", "edge test", "time view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "edge test", "layer view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "edge test", "other view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} & {b})", "update test", "time view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "layer view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "other view"): refused(
        on_filter=VIEW_BESIDE_A_TEST,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "time view", "time view"): ACCEPTED,
    ("~({a} & {b})", "time view", "layer view"): refused(
        everywhere=NOT_OF_TIME_AND_LAYER
    ),
    ("~({a} & {b})", "time view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} & {b})", "layer view", "layer view"): ACCEPTED,
    ("~({a} & {b})", "layer view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} & {b})", "other view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} | {b})", "node test", "node test"): ACCEPTED,
    ("~({a} | {b})", "node test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "node test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "node test", "time view"): ACCEPTED,
    ("~({a} | {b})", "node test", "layer view"): ACCEPTED,
    ("~({a} | {b})", "node test", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} | {b})", "edge test", "edge test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "edge test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "edge test", "time view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "edge test", "layer view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "edge test", "other view"): refused(
        on_filter=ONLY_TIME_AND_LAYER,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "update test", "update test"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "update test", "time view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "update test", "layer view"): refused(on_nodes=NOT_A_NODE_FILTER),
    ("~({a} | {b})", "update test", "other view"): refused(
        on_filter=ONLY_TIME_AND_LAYER,
        on_nodes=NOT_A_NODE_FILTER,
        on_edges=ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "time view", "time view"): ACCEPTED,
    ("~({a} | {b})", "time view", "layer view"): refused(
        everywhere=OR_OF_TIME_AND_LAYER
    ),
    ("~({a} | {b})", "time view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} | {b})", "layer view", "layer view"): ACCEPTED,
    ("~({a} | {b})", "layer view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
    ("~({a} | {b})", "other view", "other view"): refused(
        everywhere=ONLY_TIME_AND_LAYER
    ),
}

# Filters nested deeper than a pair of parts, and where each is refused. `score` is
# `Node.property("score") > 15`, `person` is `Node.node_type() == "person"`,
# `heavy` is `Edge.property("w") > 3`, `update` is `ExplodedEdge.property("w") > 3`,
# `window` is `GraphView.window(2, 7)` and `work` is `GraphView.layer("work")`.
NESTED = {
    "~score | ~window": (
        lambda: ~(Node.property("score") > 15) | ~GraphView.window(2, 7),
        refused(on_filter=VIEW_BESIDE_A_TEST),
    ),
    "~score & ~window": (
        lambda: ~(Node.property("score") > 15) & ~GraphView.window(2, 7),
        ACCEPTED,
    ),
    "score & (person | window)": (
        lambda: (Node.property("score") > 15)
        & ((Node.node_type() == "person") | GraphView.window(2, 7)),
        refused(on_filter=VIEW_BESIDE_A_TEST),
    ),
    "score | (person & window)": (
        lambda: (Node.property("score") > 15)
        | ((Node.node_type() == "person") & GraphView.window(2, 7)),
        refused(on_filter=VIEW_BESIDE_A_TEST),
    ),
    "score & ~(person | window)": (
        lambda: (Node.property("score") > 15)
        & ~((Node.node_type() == "person") | GraphView.window(2, 7)),
        ACCEPTED,
    ),
    "(score | window) & heavy": (
        lambda: ((Node.property("score") > 15) | GraphView.window(2, 7))
        & (Edge.property("w") > 3),
        refused(on_filter=VIEW_BESIDE_A_TEST, on_nodes=NOT_A_NODE_FILTER),
    ),
    "(window | work) & score": (
        lambda: (GraphView.window(2, 7) | GraphView.layer("work"))
        & (Node.property("score") > 15),
        refused(on_filter=OR_OF_TIME_AND_LAYER),
    ),
    "~(~score & ~window)": (
        lambda: ~(~(Node.property("score") > 15) & ~GraphView.window(2, 7)),
        refused(everywhere=VIEW_BESIDE_A_TEST),
    ),
    "~(score & (person | heavy))": (
        lambda: ~(
            (Node.property("score") > 15)
            & ((Node.node_type() == "person") | (Edge.property("w") > 3))
        ),
        refused(on_nodes=NOT_A_NODE_FILTER),
    ),
    "~(score | (person & heavy))": (
        lambda: ~(
            (Node.property("score") > 15)
            | ((Node.node_type() == "person") & (Edge.property("w") > 3))
        ),
        refused(on_nodes=NOT_A_NODE_FILTER),
    ),
    "(score & heavy) | (person & update)": (
        lambda: ((Node.property("score") > 15) & (Edge.property("w") > 3))
        | ((Node.node_type() == "person") & (ExplodedEdge.property("w") > 3)),
        refused(on_nodes=NOT_A_NODE_FILTER),
    ),
}


def _refusal(apply):
    """The message `apply` is refused with, None if it is accepted."""
    try:
        apply()
    except Exception as error:
        return str(error)


def _is(got, refusal):
    return got is None if refusal is None else got is not None and refusal in got


def test_the_matrix_has_a_row_for_every_combination():
    rows = {(form, *kinds) for form, *kinds in COMBINATIONS}
    for form in FORMS:
        if "{b}" in form:
            assert all(
                (form, *sorted((a, b), key=list(PARTS).index)) in rows
                for a, b in product(PARTS, repeat=2)
            ), form
        else:
            assert all((form, kind) in rows for kind in PARTS), form


@pytest.mark.parametrize("row", COMBINATIONS, ids=", ".join)
@with_variants(build)
def test_each_combination_is_refused_where_the_matrix_says(row):
    form, *kinds = row

    def check(graph):
        wrong = []
        first, second = kinds if len(kinds) == 2 else (kinds[0], None)
        pairs = product(
            PARTS[first].items(),
            PARTS[second].items() if second else [(None, None)],
        )
        for (name_a, a), (name_b, b) in pairs:
            orders = [(a, b), (b, a)] if b else [(a, b)]
            for left, right in orders:
                for site, refusal in COMBINATIONS[row].items():
                    got = _refusal(lambda: SITES[site](graph, FORMS[form](left, right)))
                    if not _is(got, refusal):
                        wrong.append((name_a, name_b, site, got))
        assert not wrong, wrong[:10]

    return check


@pytest.mark.parametrize("name, site", product(NESTED, SITES))
@with_variants(build)
def test_each_nested_filter_is_refused_where_the_table_says(name, site):
    def check(graph):
        nested, refusals = NESTED[name]
        got = _refusal(lambda: SITES[site](graph, nested()))
        assert _is(got, refusals[site]), got

    return check


@pytest.mark.xfail(strict=True, reason="#2952")
@with_variants(build)
def test_exploding_filtered_edges_lists_only_the_updates_the_filter_keeps():
    def check(graph):
        updates = graph.edges.filter(GraphView.window(2, 7)).explode()
        assert all(2 <= edge.time.t < 7 for edge in updates)

    return check
