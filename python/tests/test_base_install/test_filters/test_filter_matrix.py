"""Which filters are refused, at every site a filter is applied at.

A filter is built from parts of six test types: a test of a node, of an edge or
of an update, or a view of time, of layers or of something else (`EXAMPLES`).
`SINGLE` and `PAIRS` are the matrix: for each form, a part alone or negated, or
two parts under `&`, `|` and `~`, they map each test type (or pair of test types)
to where the filter is refused (`BySite`). `ByType` has a field per test type, so
a form that leaves one out fails at import. `NESTED` does the same for filters
nested deeper than a pair. When a refused filter becomes supported, its cell
fails and names the examples and the site.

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

from dataclasses import dataclass, fields
from typing import Callable, Generic, TypeVar

import pytest
from raphtory import filter

from utils import with_variants

Node = filter.Node
Edge = filter.Edge
ExplodedEdge = filter.ExplodedEdge
GraphView = filter.Graph

T = TypeVar("T")


@dataclass(frozen=True)
class ByType(Generic[T]):
    """One value per test type."""

    node_test: T
    edge_test: T
    update_test: T
    time_view: T
    layer_view: T
    other_view: T


@dataclass(frozen=True)
class BySite(Generic[T]):
    """One value per group of sites. A filter is accepted or refused alike at every
    site of a group: `filter` is `.filter(f)` anywhere, `nodes` is `nodes[f]`,
    `neighbours` is `[f]` on neighbours, and `edges` is `[f]` on edges and on
    exploded edges."""

    filter: T = None
    nodes: T = None
    neighbours: T = None
    edges: T = None


@dataclass(frozen=True)
class Form:
    """How a form builds a filter from its parts, and where each filter it builds is
    refused, by the test types of its parts."""

    build: Callable
    expected: ByType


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


# Examples of every test type a filter is built from.
EXAMPLES = ByType(
    node_test={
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
    edge_test={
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
    update_test={
        "property": lambda: ExplodedEdge.property("w") > 3,
        "metadata": lambda: ExplodedEdge.metadata("since") == 1,
        "is_active": lambda: ExplodedEdge.is_active(),
        "is_deleted": lambda: ExplodedEdge.is_deleted(),
        "is_valid": lambda: ExplodedEdge.is_valid(),
        "is_self_loop": lambda: ExplodedEdge.is_self_loop(),
        "windowed exists": lambda: ExplodedEdge.window(0, 5).exists(),
    },
    time_view={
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
    layer_view={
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
    other_view={
        "subgraph": lambda: GraphView.subgraph(["a", "b", "c"]),
        "exclude_nodes": lambda: GraphView.exclude_nodes(["d"]),
        "subgraph_node_types": lambda: GraphView.subgraph_node_types(["person"]),
        "valid": lambda: GraphView.valid(),
    },
)

# The sites a filter is applied at, by group.
SITES = BySite(
    filter={
        "graph.filter": lambda graph, expr: graph.filter(expr),
        "nodes.filter": lambda graph, expr: graph.nodes.filter(expr),
        "node.filter": lambda graph, expr: graph.node("a").filter(expr),
        "neighbours.filter": lambda graph, expr: graph.nodes.neighbours.filter(expr),
        "node.neighbours.filter": lambda graph, expr: graph.node("a").neighbours.filter(
            expr
        ),
        "edges.filter": lambda graph, expr: graph.edges.filter(expr),
        "edge.filter": lambda graph, expr: graph.edge("a", "b").filter(expr),
        "nodes.edges.filter": lambda graph, expr: graph.nodes.edges.filter(expr),
    },
    nodes={
        "nodes[]": lambda graph, expr: graph.nodes[expr],
    },
    neighbours={
        "neighbours[]": lambda graph, expr: graph.nodes.neighbours[expr],
        "node.neighbours[]": lambda graph, expr: graph.node("a").neighbours[expr],
    },
    edges={
        "edges[]": lambda graph, expr: graph.edges[expr],
        "node.edges[]": lambda graph, expr: graph.node("a").edges[expr],
        "nodes.edges[]": lambda graph, expr: graph.nodes.edges[expr],
        "explode[]": lambda graph, expr: graph.edges.explode()[expr],
        "edge.explode[]": lambda graph, expr: graph.edge("a", "b").explode()[expr],
    },
)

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


ACCEPTED = BySite()
# An edge or update test, which a node cannot be tested by.
NOT_ON_NODES = BySite(nodes=NOT_A_NODE_FILTER, neighbours=NOT_A_NODE_FILTER)

# Where a part alone or negated is refused, by its test type.
SINGLE = {
    "{a}": Form(
        lambda a: a,
        ByType(
            node_test=ACCEPTED,
            edge_test=NOT_ON_NODES,
            update_test=NOT_ON_NODES,
            time_view=ACCEPTED,
            layer_view=ACCEPTED,
            other_view=ACCEPTED,
        ),
    ),
    "~{a}": Form(
        lambda a: ~a,
        ByType(
            node_test=ACCEPTED,
            edge_test=NOT_ON_NODES,
            update_test=NOT_ON_NODES,
            time_view=ACCEPTED,
            layer_view=ACCEPTED,
            other_view=BySite(
                filter=ONLY_TIME_AND_LAYER,
                nodes=ONLY_TIME_AND_LAYER,
                neighbours=ONLY_TIME_AND_LAYER,
                edges=ONLY_TIME_AND_LAYER,
            ),
        ),
    ),
}

# Where two parts are refused, by the test types of the first and the second.
PAIRS = {
    "{a} & {b}": Form(
        lambda a, b: a & b,
        ByType(
            node_test=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=ACCEPTED,
                other_view=ACCEPTED,
            ),
            edge_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=NOT_ON_NODES,
                layer_view=NOT_ON_NODES,
                other_view=NOT_ON_NODES,
            ),
            update_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=NOT_ON_NODES,
                layer_view=NOT_ON_NODES,
                other_view=NOT_ON_NODES,
            ),
            time_view=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=ACCEPTED,
                other_view=ACCEPTED,
            ),
            layer_view=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=ACCEPTED,
                other_view=ACCEPTED,
            ),
            other_view=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=ACCEPTED,
                other_view=ACCEPTED,
            ),
        ),
    ),
    "{a} | {b}": Form(
        lambda a, b: a | b,
        ByType(
            node_test=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(filter=VIEW_BESIDE_A_TEST),
                layer_view=BySite(filter=VIEW_BESIDE_A_TEST),
                other_view=BySite(filter=VIEW_BESIDE_A_TEST),
            ),
            edge_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                layer_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                other_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
            ),
            update_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                layer_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                other_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
            ),
            time_view=ByType(
                node_test=BySite(filter=VIEW_BESIDE_A_TEST),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                time_view=ACCEPTED,
                layer_view=BySite(filter=OR_OF_TIME_AND_LAYER),
                other_view=BySite(filter=ONLY_TIME_AND_LAYER),
            ),
            layer_view=ByType(
                node_test=BySite(filter=VIEW_BESIDE_A_TEST),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                time_view=BySite(filter=OR_OF_TIME_AND_LAYER),
                layer_view=ACCEPTED,
                other_view=BySite(filter=ONLY_TIME_AND_LAYER),
            ),
            other_view=ByType(
                node_test=BySite(filter=VIEW_BESIDE_A_TEST),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                ),
                time_view=BySite(filter=ONLY_TIME_AND_LAYER),
                layer_view=BySite(filter=ONLY_TIME_AND_LAYER),
                other_view=BySite(filter=ONLY_TIME_AND_LAYER),
            ),
        ),
    ),
    "~({a} & {b})": Form(
        lambda a, b: ~(a & b),
        ByType(
            node_test=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                layer_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                other_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
            ),
            edge_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                layer_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                other_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
            ),
            update_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                layer_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                other_view=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
            ),
            time_view=ByType(
                node_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                time_view=ACCEPTED,
                layer_view=BySite(
                    filter=NOT_OF_TIME_AND_LAYER,
                    nodes=NOT_OF_TIME_AND_LAYER,
                    neighbours=NOT_OF_TIME_AND_LAYER,
                    edges=NOT_OF_TIME_AND_LAYER,
                ),
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            layer_view=ByType(
                node_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                time_view=BySite(
                    filter=NOT_OF_TIME_AND_LAYER,
                    nodes=NOT_OF_TIME_AND_LAYER,
                    neighbours=NOT_OF_TIME_AND_LAYER,
                    edges=NOT_OF_TIME_AND_LAYER,
                ),
                layer_view=ACCEPTED,
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            other_view=ByType(
                node_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=VIEW_BESIDE_A_TEST,
                    neighbours=VIEW_BESIDE_A_TEST,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                edge_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                update_test=BySite(
                    filter=VIEW_BESIDE_A_TEST,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=VIEW_BESIDE_A_TEST,
                ),
                time_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                layer_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
        ),
    ),
    "~({a} | {b})": Form(
        lambda a, b: ~(a | b),
        ByType(
            node_test=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=ACCEPTED,
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            edge_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=NOT_ON_NODES,
                layer_view=NOT_ON_NODES,
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            update_test=ByType(
                node_test=NOT_ON_NODES,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=NOT_ON_NODES,
                layer_view=NOT_ON_NODES,
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            time_view=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=ACCEPTED,
                layer_view=BySite(
                    filter=OR_OF_TIME_AND_LAYER,
                    nodes=OR_OF_TIME_AND_LAYER,
                    neighbours=OR_OF_TIME_AND_LAYER,
                    edges=OR_OF_TIME_AND_LAYER,
                ),
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            layer_view=ByType(
                node_test=ACCEPTED,
                edge_test=NOT_ON_NODES,
                update_test=NOT_ON_NODES,
                time_view=BySite(
                    filter=OR_OF_TIME_AND_LAYER,
                    nodes=OR_OF_TIME_AND_LAYER,
                    neighbours=OR_OF_TIME_AND_LAYER,
                    edges=OR_OF_TIME_AND_LAYER,
                ),
                layer_view=ACCEPTED,
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
            other_view=ByType(
                node_test=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                edge_test=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                update_test=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=NOT_A_NODE_FILTER,
                    neighbours=NOT_A_NODE_FILTER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                time_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                layer_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
                other_view=BySite(
                    filter=ONLY_TIME_AND_LAYER,
                    nodes=ONLY_TIME_AND_LAYER,
                    neighbours=ONLY_TIME_AND_LAYER,
                    edges=ONLY_TIME_AND_LAYER,
                ),
            ),
        ),
    ),
}

# Filters nested deeper than a pair of parts, and where each is refused. `score` is
# `Node.property("score") > 15`, `person` is `Node.node_type() == "person"`,
# `heavy` is `Edge.property("w") > 3`, `update` is `ExplodedEdge.property("w") > 3`,
# `window` is `GraphView.window(2, 7)` and `work` is `GraphView.layer("work")`.
NESTED = {
    "~score | ~window": (
        lambda: ~(Node.property("score") > 15) | ~GraphView.window(2, 7),
        BySite(filter=VIEW_BESIDE_A_TEST),
    ),
    "~score & ~window": (
        lambda: ~(Node.property("score") > 15) & ~GraphView.window(2, 7),
        ACCEPTED,
    ),
    "score & (person | window)": (
        lambda: (Node.property("score") > 15)
        & ((Node.node_type() == "person") | GraphView.window(2, 7)),
        BySite(filter=VIEW_BESIDE_A_TEST),
    ),
    "score | (person & window)": (
        lambda: (Node.property("score") > 15)
        | ((Node.node_type() == "person") & GraphView.window(2, 7)),
        BySite(filter=VIEW_BESIDE_A_TEST),
    ),
    "score & ~(person | window)": (
        lambda: (Node.property("score") > 15)
        & ~((Node.node_type() == "person") | GraphView.window(2, 7)),
        ACCEPTED,
    ),
    "(score | window) & heavy": (
        lambda: ((Node.property("score") > 15) | GraphView.window(2, 7))
        & (Edge.property("w") > 3),
        BySite(
            filter=VIEW_BESIDE_A_TEST,
            nodes=NOT_A_NODE_FILTER,
            neighbours=NOT_A_NODE_FILTER,
        ),
    ),
    "(window | work) & score": (
        lambda: (GraphView.window(2, 7) | GraphView.layer("work"))
        & (Node.property("score") > 15),
        BySite(filter=OR_OF_TIME_AND_LAYER),
    ),
    "~(~score & ~window)": (
        lambda: ~(~(Node.property("score") > 15) & ~GraphView.window(2, 7)),
        BySite(
            filter=VIEW_BESIDE_A_TEST,
            nodes=VIEW_BESIDE_A_TEST,
            neighbours=VIEW_BESIDE_A_TEST,
            edges=VIEW_BESIDE_A_TEST,
        ),
    ),
    "~(score & (person | heavy))": (
        lambda: ~(
            (Node.property("score") > 15)
            & ((Node.node_type() == "person") | (Edge.property("w") > 3))
        ),
        NOT_ON_NODES,
    ),
    "~(score | (person & heavy))": (
        lambda: ~(
            (Node.property("score") > 15)
            | ((Node.node_type() == "person") & (Edge.property("w") > 3))
        ),
        NOT_ON_NODES,
    ),
    "(score & heavy) | (person & update)": (
        lambda: ((Node.property("score") > 15) & (Edge.property("w") > 3))
        | ((Node.node_type() == "person") & (ExplodedEdge.property("w") > 3)),
        NOT_ON_NODES,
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


def _wrong(graph, examples, expected):
    """Every (examples, site, got) where a filter built from `examples` is not
    refused as `expected` says."""
    wrong = []
    for group in fields(BySite):
        refusal = getattr(expected, group.name)
        for site, apply in getattr(SITES, group.name).items():
            for names, expr in examples:
                got = _refusal(lambda: apply(graph, expr()))
                if not _is(got, refusal):
                    wrong.append((names, site, got))
    return wrong


TYPES = [test_type.name for test_type in fields(ByType)]


@pytest.mark.parametrize("form, a", [(f, a) for f in SINGLE for a in TYPES])
@with_variants(build)
def test_a_single_part_is_refused_where_the_matrix_says(form, a):
    def check(graph):
        build_form = SINGLE[form].build
        examples = [
            (name, lambda part=part: build_form(part()))
            for name, part in getattr(EXAMPLES, a).items()
        ]
        wrong = _wrong(graph, examples, getattr(SINGLE[form].expected, a))
        assert not wrong, wrong[:10]

    return check


@pytest.mark.parametrize(
    "form, a, b", [(f, a, b) for f in PAIRS for a in TYPES for b in TYPES]
)
@with_variants(build)
def test_a_pair_of_parts_is_refused_where_the_matrix_says(form, a, b):
    def check(graph):
        build_form = PAIRS[form].build
        examples = [
            ((name_a, name_b), lambda x=x, y=y: build_form(x(), y()))
            for name_a, x in getattr(EXAMPLES, a).items()
            for name_b, y in getattr(EXAMPLES, b).items()
        ]
        expected = getattr(getattr(PAIRS[form].expected, a), b)
        wrong = _wrong(graph, examples, expected)
        assert not wrong, wrong[:10]

    return check


@pytest.mark.parametrize("name", NESTED)
@with_variants(build)
def test_each_nested_filter_is_refused_where_the_table_says(name):
    def check(graph):
        nested, expected = NESTED[name]
        wrong = _wrong(graph, [(name, nested)], expected)
        assert not wrong, wrong

    return check


@pytest.mark.xfail(strict=True, reason="#2952")
@with_variants(build)
def test_exploding_filtered_edges_lists_only_the_updates_the_filter_keeps():
    def check(graph):
        updates = graph.edges.filter(GraphView.window(2, 7)).explode()
        assert all(2 <= edge.time.t < 7 for edge in updates)

    return check
