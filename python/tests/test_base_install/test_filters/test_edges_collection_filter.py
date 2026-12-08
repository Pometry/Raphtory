"""Edge-collection filtering across every filter type and combination.

Singles are checked against the graph-level filter and the chained-view references. Combinations
are checked against set algebra over the single-filter results, question by question: a filter
answers "which nodes stay" and "which edges stay", a node predicate answers the second by "both
ends stayed", and `&`, `|`, `~` combine the direct answers. Within one kind that is plain set
algebra (`~` of an edge predicate keeps the other edges; `~` of a node predicate keeps the nodes
that fail it and the edges between them; `~(a & b)` is `~a | ~b`, `~(a | b)` is `~a & ~b`).
Across kinds, `&` intersects, `|` is the union of the two answers, and `~` distributes over both
(`~(a & b)` is `~a | ~b`, `~(a | b)` is `~a & ~b`) down to the single filters.
"""

from itertools import combinations

import pytest

from raphtory import filter
from utils import with_variants

Graph = filter.Graph
Node = filter.Node
Edge = filter.Edge

TIME_VIEWS = {
    "before",
    "after",
    "window",
    "at",
    "latest",
    "snap_at",
    "snap_latest",
    "shrink_start",
    "shrink_end",
    "shrunk_window",
}
VIEWS = TIME_VIEWS | {
    "layer",
    "layers2",
    "default_layer",
    "exclude_layer",
    "exclude_layers2",
    "valid_layers",
    "exclude_valid_layers",
    "exclude_nodes",
    "subgraph",
    "subgraph_node_types",
    "valid",
}
NODE_KIND = {"node_prop", "node_name"}
# Views that restrict nodes or edges rather than time or layers: they combine
# with other views under `&` only.
ENTITY_VIEWS = {"exclude_nodes", "subgraph", "subgraph_node_types", "valid"}


def _init(graph):
    graph.add_node(5, "a", {"score": 10}, node_type="person")
    graph.add_node(10, "b", {"score": 20}, node_type="person")
    graph.add_node(15, "c", {"score": 30}, node_type="org")
    graph.add_edge(5, "a", "b", {"weight": 3}, layer="work")
    graph.add_edge(10, "b", "c", {"weight": 8}, layer="work")
    graph.add_edge(15, "c", "a", {"weight": 20}, layer="friends")
    graph.add_edge(12, "d", "d", {"weight": 4})
    graph.delete_edge(20, "a", "b", layer="work")
    # a->d: inside [3, 12) only on "friends", on "work" only after the window
    graph.add_edge(7, "a", "d", {"weight": 1}, layer="friends")
    graph.add_edge(25, "a", "d", {"weight": 1}, layer="work")
    return graph


def _views(root):
    """Each view atom, built on `root`: `Graph` for the view itself, `Edge` for the
    `.exists()` test of it."""
    return {
        "layer": root.layer("work"),
        "layers2": root.layers(["work", "friends"]),
        "before": root.before(10),
        "after": root.after(8),
        "window": root.window(3, 12),
        "at": root.at(10),
        "latest": root.latest(),
        "snap_at": root.snapshot_at(10),
        "snap_latest": root.snapshot_latest(),
        "default_layer": root.default_layer(),
        "exclude_layer": root.exclude_layer("work"),
        "exclude_layers2": root.exclude_layers(["work", "friends"]),
        "valid_layers": root.valid_layers(["work", "nope"]),
        "exclude_valid_layers": root.exclude_valid_layers(["work", "nope"]),
        "shrink_start": root.shrink_start(8),
        "shrink_end": root.shrink_end(12),
        "shrunk_window": root.window(3, 20).shrink_start(8).shrink_end(12),
        "exclude_nodes": root.exclude_nodes(["c", "nope"]),
        "subgraph": root.subgraph(["a", "b", "d"]),
        "subgraph_node_types": root.subgraph_node_types(["person"]),
        "valid": root.valid(),
    }


def _exists():
    """Each view atom as the edge test "exists in the view"."""
    return {name: view.exists() for name, view in _views(Edge).items()}


def _atoms():
    return {
        "edge_prop": Edge.property("weight") > 5,
        "src": Edge.src().name() == "a",
        "dst": Edge.dst().name() == "c",
        "node_prop": Node.property("score") > 15,
        "node_name": Node.name().is_in(["b", "c"]),
        **_views(Graph),
        "is_valid": Edge.is_valid(),
        "is_deleted": Edge.is_deleted(),
        "is_active": Edge.is_active(),
        "self_loop": Edge.is_self_loop(),
    }


def _kind(name):
    return "view" if name in VIEWS else ("node" if name in NODE_KIND else "edge")


def _has_view(a, b):
    # On `filter()` a view expression is pinned on its own
    # (`test_a_view_and_a_predicate_are_each_read_on_the_base_graph_on_filter`). On
    # `edges[]` it is an existence test like any other expression
    # (`test_a_view_expression_is_an_existence_test_on_select`).
    return a in VIEWS or b in VIEWS


def _ids(collection):
    return frozenset(e.id for e in collection)


def _outside(graph, view):
    """The edges that exist outside `view`, a chained time or layer view of `graph`: before
    or after its window, or on a layer it leaves out."""
    start, end = view.start.t, view.end.t
    if start is None and end is None:
        return _ids(graph.exclude_valid_layers(view.unique_layers).edges)
    outside = frozenset()
    if start is not None:
        outside |= _ids(graph.before(start).edges)
    if end is not None:
        outside |= _ids(graph.after(end - 1).edges)
    return outside


def _view_references(graph):
    """Each view atom spelled as the equivalent chained view."""
    return {
        "layer": graph.layers(["work"]),
        "layers2": graph.layers(["work", "friends"]),
        "before": graph.before(10),
        "after": graph.after(8),
        "window": graph.window(3, 12),
        "at": graph.at(10),
        "latest": graph.latest(),
        "snap_at": graph.snapshot_at(10),
        "snap_latest": graph.snapshot_latest(),
        "default_layer": graph.default_layer(),
        "exclude_layer": graph.exclude_layer("work"),
        "exclude_layers2": graph.exclude_layers(["work", "friends"]),
        "valid_layers": graph.valid_layers(["work", "nope"]),
        "exclude_valid_layers": graph.exclude_valid_layers(["work", "nope"]),
        "shrink_start": graph.shrink_start(8),
        "shrink_end": graph.shrink_end(12),
        "shrunk_window": graph.window(3, 20).shrink_start(8).shrink_end(12),
        "exclude_nodes": graph.exclude_nodes(["c", "nope"]),
        "subgraph": graph.subgraph(["a", "b", "d"]),
        "subgraph_node_types": graph.subgraph_node_types(["person"]),
        "valid": graph.valid(),
    }


# What each non-view atom selects, evaluated directly over the collection. Node
# filters keep the edges whose *both* endpoints pass, which is how a node filter
# reduces onto an edge.
def _node_scores(graph, threshold):
    return {
        node.name
        for node in graph.nodes
        if (node.properties.get("score") or 0) > threshold
    }


def _both_endpoints(graph, names):
    return {
        edge.id
        for edge in graph.edges
        if edge.src.name in names and edge.dst.name in names
    }


def _all_names(graph):
    return {node.name for node in graph.nodes}


def _node_sets(graph):
    """The node set each node-kind atom keeps."""
    return {
        "node_prop": _node_scores(graph, 15),
        "node_name": {"b", "c"},
    }


def _predicate_references(graph):
    return {
        "edge_prop": {
            e.id for e in graph.edges if (e.properties.get("weight") or 0) > 5
        },
        "src": {e.id for e in graph.edges if e.src.name == "a"},
        "dst": {e.id for e in graph.edges if e.dst.name == "c"},
        "node_prop": _both_endpoints(graph, _node_sets(graph)["node_prop"]),
        "node_name": _both_endpoints(graph, _node_sets(graph)["node_name"]),
        "is_valid": {e.id for e in graph.edges if e.is_valid()},
        "is_deleted": {e.id for e in graph.edges if e.is_deleted()},
        "is_active": {e.id for e in graph.edges if e.is_active()},
        "self_loop": {e.id for e in graph.edges if e.src.name == e.dst.name},
    }


def _singles(graph):
    """What each atom selects, computed *without* the subscript under test.

    Reading these back through `graph.edges[atom]` would make the expectations
    below agree with the thing they are meant to check: where a single filter
    fails open, `EVERYTHING & X == X`, so a combination that dropped a term
    matches its expectation and the pins report a live bug as fixed. Views are
    referenced through the equivalent chained view instead, and predicates are
    evaluated over the collection directly.
    """
    views = _view_references(graph)
    singles = {
        name: frozenset(ids) for name, ids in _predicate_references(graph).items()
    }
    singles.update({name: _ids(view.edges) for name, view in views.items()})
    missing = set(_atoms()) - set(singles)
    assert not missing, f"no independent reference for {sorted(missing)}"
    return singles


def _negations(graph, single):
    """What `~atom` selects on edges: the other edges for an edge predicate; for a node
    predicate, the edges between the nodes that fail it."""
    every = _ids(graph.edges)
    node_sets = _node_sets(graph)
    negated = {}
    for name, ids in single.items():
        if name in VIEWS:
            continue
        if name in NODE_KIND:
            outside = _all_names(graph) - node_sets[name]
            negated[name] = frozenset(_both_endpoints(graph, outside))
        else:
            negated[name] = every - ids
    return negated


@with_variants(_init)
def test_single_filters_match_graph_filter_and_chained_views():
    def check(graph):
        atoms, mismatches = _atoms(), []
        view_ref = _view_references(graph)
        for name, expr in atoms.items():
            got = _ids(graph.edges[expr])
            if got != _ids(graph.filter(expr).edges):
                mismatches.append(f"{name}: edges[] vs filter()")
            if name in view_ref and got != _ids(view_ref[name].edges):
                mismatches.append(f"{name}: edges[] vs chained view")
        assert not mismatches, mismatches

    return check


@with_variants(_init)
def test_valid_layers_ignore_an_unknown_layer_where_layers_raises():
    """`valid_layers` / `exclude_valid_layers` skip a name the graph does not have;
    `layers` / `exclude_layers` raise on it. There is no layer "nope".

    ```text
                   5  7 10   12   15   20   25
    a→b  [work]    ●                   ✕
    b→c  [work]         ●
    d→d  [_default]          ●
    c→a  [friends]                ●
    a→d  [friends]    ●
    a→d  [work]                             ●
    ```

    a→d has updates on both sides, so it is in both lists.
    """

    def check(graph):
        work = _ids(graph.layers(["work"]).edges)
        not_work = _ids(graph.exclude_layers(["work"]).edges)
        assert work == {("a", "b"), ("b", "c"), ("a", "d")}
        assert not_work == {("d", "d"), ("c", "a"), ("a", "d")}
        valid = Graph.valid_layers(["work", "nope"])
        exclude_valid = Graph.exclude_valid_layers(["work", "nope"])
        assert _ids(graph.filter(valid).edges) == work
        assert _ids(graph.edges[valid]) == work
        assert _ids(graph.filter(exclude_valid).edges) == not_work
        assert _ids(graph.edges[exclude_valid]) == not_work
        for strict in (
            Graph.layers(["work", "nope"]),
            Graph.exclude_layers(["work", "nope"]),
        ):
            with pytest.raises(Exception, match="nope"):
                graph.filter(strict)

    return check


@with_variants(_init)
def test_edge_collection_time_view_actually_narrows():
    def check(graph):
        # The failing direction was silent and open: `before` must drop the later edges, not keep
        # the whole collection.
        narrowed = graph.edges[Graph.before(10)]
        assert len(narrowed) < len(graph.edges)
        assert ("c", "a") not in _ids(narrowed)

    return check


def _combinations_follow_set_algebra(mixed):
    """The `&`, `|` and `~` combinations of every pair of atoms, checked against set
    algebra over the single-atom results. `mixed` picks, of a node atom with an edge atom,
    only the `|` combinations (`"or"`) or only the `~` ones (`"not"`)."""

    def check(graph):
        atoms, single = _atoms(), _singles(graph)
        negated = _negations(graph, single)
        node_sets = _node_sets(graph)
        every = _ids(graph.edges)
        cases = []
        mixed_cases = {"or": [], "not": []}
        select_only = set()
        for a, b in combinations(atoms, 2):
            cases.append((f"{a} & {b}", atoms[a] & atoms[b], single[a] & single[b]))
            if _has_view(a, b):
                # on `edges[]` a view expression is an existence test, so `|` on it is a union
                # too; on `filter()` a view under `|` is refused
                select_only.update({f"{a} & {b}", f"{a} | {b}"})
                cases.append((f"{a} | {b}", atoms[a] | atoms[b], single[a] | single[b]))
                continue
            if _kind(a) == _kind(b) == "node":
                # Node predicates combine on nodes first: an edge stays when both
                # ends pass `a or b`, which is more than the union of the two
                # both-ends sets (an edge whose ends pass different expressions stays).
                either = node_sets[a] | node_sets[b]
                both = node_sets[a] & node_sets[b]
                cases.append(
                    (f"{a} | {b}", atoms[a] | atoms[b], _both_endpoints(graph, either))
                )
                cases.append(
                    (
                        f"~({a} & {b})",
                        ~(atoms[a] & atoms[b]),
                        _both_endpoints(graph, _all_names(graph) - both),
                    )
                )
                cases.append(
                    (
                        f"~({a} | {b})",
                        ~(atoms[a] | atoms[b]),
                        negated[a] & negated[b],
                    )
                )
            elif _kind(a) == _kind(b):
                cases.append((f"{a} | {b}", atoms[a] | atoms[b], single[a] | single[b]))
                cases.append(
                    (
                        f"~({a} & {b})",
                        ~(atoms[a] & atoms[b]),
                        negated[a] | negated[b],
                    )
                )
                cases.append(
                    (
                        f"~({a} | {b})",
                        ~(atoms[a] | atoms[b]),
                        negated[a] & negated[b],
                    )
                )
            else:
                # An `or` across kinds is the union of what each expression keeps: the
                # edge expression's edges plus the edges with both ends in the node expression.
                mixed_cases["or"].append(
                    (f"{a} | {b}", atoms[a] | atoms[b], single[a] | single[b])
                )
                # `~` distributes over the combination (De Morgan)
                mixed_cases["not"].append(
                    (
                        f"~({a} & {b})",
                        ~(atoms[a] & atoms[b]),
                        negated[a] | negated[b],
                    )
                )
                mixed_cases["not"].append(
                    (
                        f"~({a} | {b})",
                        ~(atoms[a] | atoms[b]),
                        negated[a] & negated[b],
                    )
                )
        exists = _exists()
        views = _view_references(graph)
        for a in atoms:
            if a in ENTITY_VIEWS:
                with pytest.raises(Exception, match="time and layer views"):
                    graph.edges[~atoms[a]]
                cases.append((f"~{a}.exists()", ~exists[a], every - single[a]))
            elif a in VIEWS:
                # `~` of a view is "exists in the graph `~` keeps": outside the view.
                # "Does not exist in the view" is `~` of its `.exists()` test.
                cases.append((f"~{a}", ~atoms[a], _outside(graph, views[a])))
                cases.append((f"~{a}.exists()", ~exists[a], every - single[a]))
            else:
                cases.append((f"~{a}", ~atoms[a], negated[a]))
        cases.append(
            (
                "layer & (edge_prop | src)",
                atoms["layer"] & (atoms["edge_prop"] | atoms["src"]),
                single["layer"] & (single["edge_prop"] | single["src"]),
            )
        )
        mismatches = []
        for label, expr, want in mixed_cases[mixed] if mixed else cases:
            paths = [("edges[]", lambda: _ids(graph.edges[expr]))]
            if label not in select_only:
                paths.append(("filter()", lambda: _ids(graph.filter(expr).edges)))
            for path, read in paths:
                got = read()
                if got != want:
                    mismatches.append(
                        f"[{path}] {label}: got {sorted(got)} want {sorted(want)}"
                    )
        assert not mismatches, "\n".join(mismatches)

    return check


@with_variants(_init)
def test_combinations_follow_set_algebra():
    return _combinations_follow_set_algebra(mixed=False)


@with_variants(_init)
def test_mixed_combinations_follow_set_algebra():
    return _combinations_follow_set_algebra(mixed="or")


@with_variants(_init)
def test_mixed_negations_follow_set_algebra():
    return _combinations_follow_set_algebra(mixed="not")


@with_variants(_init)
def test_nested_edge_collection_matches_the_graph_filter():
    def check(graph):
        atoms = _atoms()
        working = dict(atoms)
        working["edge_prop & layer"] = atoms["edge_prop"] & atoms["layer"]
        working["edge_prop | src"] = atoms["edge_prop"] | atoms["src"]
        working["~edge_prop"] = ~atoms["edge_prop"]
        for label, expr in working.items():
            indexed = sorted(e.id for es in graph.nodes.edges[expr] for e in es)
            reference = sorted(
                e.id for es in graph.filter(expr).nodes.edges for e in es
            )
            assert indexed == reference, label

    return check


def _subset(atoms):
    """A representative slice of the working shapes: one atom per family plus one composite each."""
    return {
        "edge_prop": atoms["edge_prop"],
        "node_prop": atoms["node_prop"],
        "window": atoms["window"],
        "layer": atoms["layer"],
        "is_deleted": atoms["is_deleted"],
        "edge_prop & layer": atoms["edge_prop"] & atoms["layer"],
        "edge_prop | dst": atoms["edge_prop"] | atoms["dst"],
        "~edge_prop": ~atoms["edge_prop"],
    }


@with_variants(_init)
def test_single_node_edge_collection_selects_incident_edges():
    def check(graph):
        atoms, single = _atoms(), _singles(graph)
        every = _ids(graph.edges)
        want_sets = {
            "edge_prop": single["edge_prop"],
            "node_prop": single["node_prop"],
            "window": single["window"],
            "layer": single["layer"],
            "is_deleted": single["is_deleted"],
            "edge_prop & layer": single["edge_prop"] & single["layer"],
            "edge_prop | dst": single["edge_prop"] | single["dst"],
            "~edge_prop": every - single["edge_prop"],
        }
        exprs = _subset(atoms)
        for name in ("a", "b"):
            node = graph.node(name)
            incident = _ids(node.edges)
            for label, expr in exprs.items():
                got = _ids(node.edges[expr])
                assert got == incident & want_sets[label], f"node {name}: {label}"
                # A node filter the anchor itself fails leaves it with no edges.
                filtered_node = graph.filter(expr).node(name)
                reference = (
                    _ids(filtered_node.edges)
                    if filtered_node is not None
                    else frozenset()
                )
                assert got == reference, f"node {name}: {label} vs graph filter"

    return check


@with_variants(_init)
def test_hop_from_selected_edges_returns_unfiltered_endpoints():
    def check(graph):
        atoms, single = _atoms(), _singles(graph)
        every = _ids(graph.edges)
        want_sets = {
            "edge_prop": single["edge_prop"],
            "node_prop": single["node_prop"],
            "window": single["window"],
            "layer": single["layer"],
            "is_deleted": single["is_deleted"],
            "edge_prop & layer": single["edge_prop"] & single["layer"],
            "edge_prop | dst": single["edge_prop"] | single["dst"],
            "~edge_prop": every - single["edge_prop"],
        }
        for label, expr in _subset(atoms).items():
            selected = graph.edges[expr]
            assert sorted(n.name for n in selected.src) == sorted(
                s for s, _ in want_sets[label]
            ), f"{label}: src"
            assert sorted(n.name for n in selected.dst) == sorted(
                d for _, d in want_sets[label]
            ), f"{label}: dst"
        # `[...]` selects but hands the endpoints back unfiltered: through a window that excludes
        # c's outgoing edge, hopped c still sees its whole neighbourhood.
        for n in graph.edges[Graph.window(3, 12)].dst:
            if n.name == "c":
                assert n.out_degree() == 1

    return check


@with_variants(_init)
def test_a_view_and_a_predicate_are_each_read_on_the_base_graph_on_filter():
    """On `filter()`, `view & X` keeps what exists in the view and in `graph.filter(X)`.
    Two views intersect.
    """

    def check(graph):
        atoms, views = _atoms(), _view_references(graph)
        mismatches = []
        for v, viewed in views.items():
            for name, atom in atoms.items():
                if name in VIEWS:
                    continue
                # Each expression is read on the base graph; to filter inside a window use
                # graph.window(..).filter(..).
                want = _ids(viewed.edges) & _ids(graph.filter(atom).edges)
                got = _ids(graph.filter(atoms[v] & atom).edges)
                if got != want:
                    mismatches.append(
                        f"[filter()] {v} & {name}: got {sorted(got)} want {sorted(want)}"
                    )
        # Two views: the updates in both, which is what the chained view keeps.
        want = _ids(graph.window(3, 12).layers(["work"]).edges)
        # a->d is in both views but has no "work" update inside the window
        assert ("a", "d") not in want and ("a", "d") in _ids(
            graph.window(3, 12).edges
        ) & _ids(graph.layers(["work"]).edges)
        got = _ids(graph.filter(atoms["window"] & atoms["layer"]).edges)
        if got != want:
            mismatches.append(
                f"[filter()] window & layer: got {sorted(got)} want {sorted(want)}"
            )
        assert not mismatches, "\n".join(mismatches)

    return check


@with_variants(_init)
def test_a_view_expression_is_an_existence_test_on_select():
    """On `edges[]`, a view expression asks "does the edge exist in that view?" and every other
    expression reads the collection's own graph, so `view & X` is the intersection of the two
    answers. The view does not scope `X`: `window(3, 12) & score > 15` keeps b->c, whose
    endpoints only get those scores at 10 and 15, where inside the window c has none.
    """

    def check(graph):
        atoms, views = _atoms(), _view_references(graph)
        mismatches = []
        for v, viewed in views.items():
            for name, atom in atoms.items():
                if name in VIEWS:
                    continue
                want = _ids(viewed.edges) & _ids(graph.edges[atom])
                got = _ids(graph.edges[atoms[v] & atom])
                if got != want:
                    mismatches.append(
                        f"[edges[]] {v} & {name}: got {sorted(got)} want {sorted(want)}"
                    )
        # each view expression is its own existence test; they do not chain into one view
        want = _ids(graph.window(3, 12).edges) & _ids(graph.layers(["work"]).edges)
        got = _ids(graph.edges[atoms["window"] & atoms["layer"]])
        if got != want:
            mismatches.append(
                f"[edges[]] window & layer: got {sorted(got)} want {sorted(want)}"
            )
        assert graph.edges[atoms["window"] & atoms["node_prop"]].id.collect() == [
            ("b", "c")
        ]
        assert not mismatches, "\n".join(mismatches)

    return check


@with_variants(_init)
def test_a_view_under_or_or_not_is_a_test_on_select_and_refused_on_filter():
    """On `edges[]` a view expression is an existence test, so `|` on it has its plain set
    meaning. On `filter()` there is no graph that is "layered or heavy", so the same filters
    are refused there, when applied. `~` of an expression with a view is "exists in the graph
    `~` keeps": for a view alone, the other layers, on both. `~` distributes first, so
    `~(edge_prop | layer)` is the graph `~edge_prop & ~layer` keeps, on both, where
    `~(edge_prop & layer)` is the `|` that has no graph, so it is refused on both. "Not in the
    layer" is `~` of the `.exists()` test.
    """

    def check(graph):
        atoms, single = _atoms(), _singles(graph)
        every = _ids(graph.edges)
        cases = {
            "edge_prop | layer": (
                atoms["edge_prop"] | atoms["layer"],
                single["edge_prop"] | single["layer"],
            ),
            "(edge_prop & layer) | src": (
                (atoms["edge_prop"] & atoms["layer"]) | atoms["src"],
                (single["edge_prop"] & single["layer"]) | single["src"],
            ),
        }
        for label, (expr, want) in cases.items():
            assert _ids(graph.edges[expr]) == want, label
            with pytest.raises(Exception, match="view"):
                graph.filter(expr)
        not_in_layer = ~_exists()["layer"]
        assert _ids(graph.edges[not_in_layer]) == every - single["layer"]
        # a→d is on "work" and on "friends": it exists outside the layer, so `~layer`
        # keeps it where `~layer.exists()` does not
        other_layers = _ids(graph.exclude_layer("work").edges)
        assert _ids(graph.edges[~atoms["layer"]]) == other_layers
        assert _ids(graph.filter(~atoms["layer"]).edges) == other_layers
        mixed = ~(atoms["edge_prop"] & atoms["layer"])
        with pytest.raises(Exception, match="exists"):
            graph.edges[mixed]
        with pytest.raises(Exception, match="view"):
            graph.filter(mixed)
        complement = ~(atoms["edge_prop"] | atoms["layer"])
        want = (every - single["edge_prop"]) & other_layers
        assert _ids(graph.edges[complement]) == want
        assert _ids(graph.filter(complement).edges) == want
        # the same on nodes: a and d fail `score > 15` and exist outside "work"
        complement = ~(atoms["node_prop"] | atoms["layer"])
        assert sorted(graph.nodes[complement].name) == ["a", "d"]
        assert sorted(graph.filter(complement).nodes.name) == ["a", "d"]

    return check


@with_variants(_init)
def test_a_view_on_a_collection_is_its_exists_test():
    """On `nodes[]`, `edges[]` and exploded edges a view expression is the `.exists()` test of
    the collection's items, read through the same view: once per node, once per edge, once per
    exploded edge."""

    def exploded(collection):
        return sorted(
            (e.src.name, e.dst.name, e.time.t, e.layer_name) for e in collection
        )

    def check(graph):
        views = _views(Graph)
        nodes, edges = _views(Node), _views(Edge)
        exploded_edges = _views(filter.ExplodedEdge)
        mismatches = []
        for name, view in views.items():
            if sorted(graph.nodes[view].name) != sorted(
                graph.nodes[nodes[name].exists()].name
            ):
                mismatches.append(f"[nodes[]] {name}")
            if _ids(graph.edges[view]) != _ids(graph.edges[edges[name].exists()]):
                mismatches.append(f"[edges[]] {name}")
            instances = graph.edges.explode()
            if exploded(instances[view]) != exploded(
                instances[exploded_edges[name].exists()]
            ):
                mismatches.append(f"[explode()[]] {name}")
        assert not mismatches, mismatches
        # not vacuous: the window keeps some of each, and drops some
        window = Edge.window(3, 12).exists()
        assert _ids(graph.edges[window]) == _ids(graph.window(3, 12).edges)
        assert _ids(graph.edges[window]) != _ids(graph.edges)

    return check


def _init_windowed(graph):
    graph.add_edge(1, "a", "b", layer="x")
    graph.add_edge(7, "a", "b", layer="y")
    graph.add_edge(2, "b", "c", layer="x")
    return graph


def _updates(exploded):
    return sorted((e.id, e.time.t, e.layer_name) for e in exploded)


@with_variants(_init_windowed)
def test_a_window_on_an_edge_collection_scopes_explode_and_select():
    """A window on a collection keeps its members and narrows how each is seen, so `explode`
    gives each member's updates inside the window and `select` asks its question there.
    """

    def check(graph):
        windowed = graph.edges.window(5, 10)
        each = [e.window(5, 10) for e in graph.edges]
        assert _ids(windowed) == _ids(graph.edges)
        assert _updates(windowed.explode()) == _updates(
            update for e in each for update in e.explode()
        )
        assert _ids(windowed[Edge.is_active()]) == {e.id for e in each if e.is_active()}
        assert _ids(windowed[Edge.exists()]) == _ids(graph.window(5, 10).edges)

        nested = graph.nodes.edges.window(5, 10)
        assert [_updates(edges) for edges in nested.explode()] == [
            _updates(update for e in n.edges for update in e.window(5, 10).explode())
            for n in graph.nodes
        ]
        assert [_ids(edges) for edges in nested[Edge.is_active()]] == [
            {e.id for e in n.edges if e.window(5, 10).is_active()} for n in graph.nodes
        ]

    return check
