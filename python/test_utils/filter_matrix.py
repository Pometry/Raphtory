"""Filter shapes and the places a filter is applied, shared by the local and the
server tests of how filters combine.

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

The tests the shapes are made of:

    score    node score > 15                  a, b
    person   node type == "person"            a, b
    heavy    edge's latest w > 3              a→b, c→c
    update   an update with w > 3             a→b@6, b→c@3, c→c@8
    window   the window [2, 7)
    work     the layer "work"
    abc      the subgraph of a, b and c

`BLOCKS` holds every test and view a filter can be built from, by kind.
"""

from raphtory import filter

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


def score():
    return Node.property("score") > 15


def person():
    return Node.node_type() == "person"


def heavy():
    return Edge.property("w") > 3


def update():
    return ExplodedEdge.property("w") > 3


def window():
    return GraphView.window(2, 7)


def work():
    return GraphView.layer("work")


def abc():
    return GraphView.subgraph(["a", "b", "c"])


SHAPES = {
    "score": score,
    "heavy": heavy,
    "update": update,
    "window": window,
    "abc": abc,
    "~score": lambda: ~score(),
    "~heavy": lambda: ~heavy(),
    "~update": lambda: ~update(),
    "~window": lambda: ~window(),
    "~abc": lambda: ~abc(),
    "score & person": lambda: score() & person(),
    "score | person": lambda: score() | person(),
    "score & heavy": lambda: score() & heavy(),
    "score | heavy": lambda: score() | heavy(),
    "score & update": lambda: score() & update(),
    "heavy & update": lambda: heavy() & update(),
    "heavy | update": lambda: heavy() | update(),
    "score & window": lambda: score() & window(),
    "score | window": lambda: score() | window(),
    "window & work": lambda: window() & work(),
    "window | work": lambda: window() | work(),
    "heavy | window": lambda: heavy() | window(),
    "abc | window": lambda: abc() | window(),
    "~(score & person)": lambda: ~(score() & person()),
    "~(score | window)": lambda: ~(score() | window()),
    "~(score & window)": lambda: ~(score() & window()),
    "~score | ~window": lambda: ~score() | ~window(),
    "~score & ~window": lambda: ~score() & ~window(),
    "~(heavy | window)": lambda: ~(heavy() | window()),
    "~(window & work)": lambda: ~(window() & work()),
    "~(window | work)": lambda: ~(window() | work()),
    "score & (person | window)": lambda: score() & (person() | window()),
    "score | (person & window)": lambda: score() | (person() & window()),
    "~(score & (person | heavy))": lambda: ~(score() & (person() | heavy())),
    "(score | window) & heavy": lambda: (score() | window()) & heavy(),
    "~(~score & ~window)": lambda: ~(~score() & ~window()),
    "score & ~(person | window)": lambda: score() & ~(person() | window()),
    "(window | work) & score": lambda: (window() | work()) & score(),
    "~(score | (person & heavy))": lambda: ~(score() | (person() & heavy())),
    "(score & heavy) | (person & update)": lambda: (score() & heavy())
    | (person() & update()),
}


def node_names(nodes):
    return sorted(node.name for node in nodes)


def edge_names(edges):
    return sorted(f"{edge.src.name}{edge.dst.name}" for edge in edges)


def update_names(edges):
    return sorted(f"{edge.src.name}{edge.dst.name}@{edge.time.t}" for edge in edges)


def neighbour_names(graph, expr):
    return sorted(
        {name for names in graph.nodes.neighbours[expr].name for name in names}
    )


def what_each_node_sees(nodes):
    return sorted((node.name, sorted(node.neighbours.name)) for node in nodes)


def nested_names(nested):
    return sorted({name for names in nested.name for name in names})


# Each site applies a filter and names what it keeps. `.filter(f)` keeps every
# member it is called on, so its sites name what lies to its right.
SITES = {
    "filter.nodes": lambda graph, expr: node_names(graph.filter(expr).nodes),
    "filter.edges": lambda graph, expr: edge_names(graph.filter(expr).edges),
    "nodes.filter": lambda graph, expr: what_each_node_sees(graph.nodes.filter(expr)),
    "node.filter": lambda graph, expr: sorted(
        graph.node("a").filter(expr).neighbours.name
    ),
    "neighbours.filter": lambda graph, expr: nested_names(
        graph.nodes.neighbours.filter(expr).neighbours
    ),
    "edges.filter": lambda graph, expr: update_names(
        graph.edges.filter(expr).explode()
    ),
    "edge.filter": lambda graph, expr: update_names(
        graph.edge("a", "b").filter(expr).explode()
    ),
    "nodes[]": lambda graph, expr: node_names(graph.nodes[expr]),
    "neighbours[]": neighbour_names,
    "node.neighbours[]": lambda graph, expr: node_names(
        graph.node("a").neighbours[expr]
    ),
    "edges[]": lambda graph, expr: edge_names(graph.edges[expr]),
    "node.edges[]": lambda graph, expr: edge_names(graph.node("a").edges[expr]),
    "nodes.edges[]": lambda graph, expr: sorted(
        name for edges in graph.nodes.edges[expr] for name in edge_names(edges)
    ),
    "explode[]": lambda graph, expr: update_names(graph.edges.explode()[expr]),
    "edge.explode[]": lambda graph, expr: update_names(
        graph.edge("a", "b").explode()[expr]
    ),
}

# Every site behaves like one of three places: `.filter(f)`, `[f]` on nodes, or
# `[f]` on edges.
FILTER, NODE_SELECT, EDGE_SELECT = "filter", "node select", "edge select"
PLACE = {
    "filter.nodes": FILTER,
    "filter.edges": FILTER,
    "nodes.filter": FILTER,
    "node.filter": FILTER,
    "neighbours.filter": FILTER,
    "edges.filter": FILTER,
    "edge.filter": FILTER,
    "nodes[]": NODE_SELECT,
    "neighbours[]": NODE_SELECT,
    "node.neighbours[]": NODE_SELECT,
    "edges[]": EDGE_SELECT,
    "node.edges[]": EDGE_SELECT,
    "nodes.edges[]": EDGE_SELECT,
    "explode[]": EDGE_SELECT,
    "edge.explode[]": EDGE_SELECT,
}

# Every test and view a filter can be built from, by kind.
BLOCKS = {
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
