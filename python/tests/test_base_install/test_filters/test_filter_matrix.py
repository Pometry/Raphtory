"""How filters combine, at every site a filter is applied at.

For each filter from `filter_matrix` at each site, this file checks whether it is
accepted or refused and what an accepted filter keeps (`EXPECTED`), and that the
negation and distribution laws hold wherever both sides are accepted.
`COMBINATIONS` gives the same answer for every kind of part, alone and in pairs,
so every test and view is checked at every site. The fixture is drawn in
`filter_matrix`.
"""

from itertools import product

import pytest
from raphtory import Graph

from filter_matrix import (
    FILTERS,
    ON_EDGES,
    ON_FILTER,
    ON_NODES,
    PARTS,
    SITES,
    Edge,
    ExplodedEdge,
    GraphView,
    Node,
    build,
    edge_names,
    heavy,
    node_names,
    person,
    score,
    update,
    update_names,
    window,
    work,
)
from utils import with_variants


class Refusal(str):
    """The message a filter is refused with."""


NOT_A_NODE_FILTER = Refusal("Expression is not a node filter")
VIEW_BESIDE_A_TEST = Refusal(
    "a view under `or`, or under `not` of an `and`, combines only with other views"
)
ONLY_TIME_AND_LAYER = Refusal("only time and layer views combine under `or` or `not`")
OR_OF_TIME_AND_LAYER = Refusal(
    "an `or` of views that restrict both time and layers differently is not one view"
)
NOT_OF_TIME_AND_LAYER = Refusal(
    "a `not` of a view that restricts both time and layers is not one view"
)


def refused(on_filter=None, on_nodes=None, on_edges=None, everywhere=None):
    """The refusal at every site, None where the filter is accepted: `on_filter` at
    the sites of `filter()`, `on_nodes` at `nodes[]` and `neighbours[]`, `on_edges`
    at `edges[]` and `explode()[]`."""
    groups = ((ON_FILTER, on_filter), (ON_NODES, on_nodes), (ON_EDGES, on_edges))
    return {site: refusal or everywhere for sites, refusal in groups for site in sites}


ACCEPTED = refused()


def expected(filter_nodes, nodes, edges, updates):
    """What a filter keeps on the event graph, or its refusal, at `filter(f).nodes`,
    `nodes[f]`, `edges[f]` and `edges.explode()[f]`."""
    return {
        "filter.nodes": filter_nodes,
        "nodes[]": nodes,
        "edges[]": edges,
        "explode[]": updates,
    }


def _refusal(cell):
    return cell if isinstance(cell, Refusal) else None


def _refusals(row):
    """The refusal at every site, read off a row of `EXPECTED`."""
    return refused(
        on_filter=_refusal(row["filter.nodes"]),
        on_nodes=_refusal(row["nodes[]"]),
        on_edges=_refusal(row["edges[]"]),
    )


# Each filter at four sites. The other sites accept or refuse it as the site of
# their group here does.
# Node d exists only through a→d, so a filtered graph that hides a→d has no d.
# An edge test on `explode()[]` is asked of each update.
EXPECTED = {
    "score": expected(filter_nodes="a b", nodes="a b", edges="ab", updates="ab@1 ab@6"),
    "heavy": expected(
        filter_nodes="a b c e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab cc",
        updates="ab@6 bc@3 cc@8",
    ),
    "update": expected(
        filter_nodes="a b c e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab bc cc",
        updates="ab@6 bc@3 cc@8",
    ),
    "window": expected(
        filter_nodes="a b c d",
        nodes="a b c d",
        edges="ab ad bc",
        updates="ab@6 ad@2 bc@3",
    ),
    "abc": expected(
        filter_nodes="a b c",
        nodes="a b c",
        edges="ab bc cc",
        updates="ab@1 ab@6 bc@10 bc@3 cc@8",
    ),
    "~score": expected(filter_nodes="c e", nodes="c d e", edges="cc", updates="cc@8"),
    "~heavy": expected(
        filter_nodes="a b c d e",
        nodes=NOT_A_NODE_FILTER,
        edges="ad bc",
        updates="ab@1 ad@2 bc@10",
    ),
    "~update": expected(
        filter_nodes="a b c d e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab ad bc",
        updates="ab@1 ad@2 bc@10",
    ),
    "~window": expected(
        filter_nodes="a b c e",
        nodes="a b c e",
        edges="ab bc cc",
        updates="ab@1 bc@10 cc@8",
    ),
    "~abc": refused(everywhere=ONLY_TIME_AND_LAYER),
    "score & person": expected(
        filter_nodes="a b", nodes="a b", edges="ab", updates="ab@1 ab@6"
    ),
    "score | person": expected(
        filter_nodes="a b", nodes="a b", edges="ab", updates="ab@1 ab@6"
    ),
    "score & heavy": expected(
        filter_nodes="a b", nodes=NOT_A_NODE_FILTER, edges="ab", updates="ab@6"
    ),
    "score | heavy": expected(
        filter_nodes="a b c e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab cc",
        updates="ab@1 ab@6 bc@3 cc@8",
    ),
    "score & update": expected(
        filter_nodes="a b", nodes=NOT_A_NODE_FILTER, edges="ab", updates="ab@6"
    ),
    "heavy & update": expected(
        filter_nodes="a b c e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab cc",
        updates="ab@6 bc@3 cc@8",
    ),
    "heavy | update": expected(
        filter_nodes="a b c e",
        nodes=NOT_A_NODE_FILTER,
        edges="ab bc cc",
        updates="ab@6 bc@3 cc@8",
    ),
    "score & window": expected(
        filter_nodes="a b", nodes="a b", edges="ab", updates="ab@6"
    ),
    "score | window": expected(
        filter_nodes=VIEW_BESIDE_A_TEST,
        nodes="a b c d",
        edges="ab ad bc",
        updates="ab@1 ab@6 ad@2 bc@3",
    ),
    "window & work": expected(
        filter_nodes="a b c", nodes="a b c", edges="ab bc", updates="ab@6 bc@3"
    ),
    "window | work": expected(
        filter_nodes=OR_OF_TIME_AND_LAYER,
        nodes="a b c d e",
        edges="ab ad bc",
        updates="ab@6 ad@2 bc@3",
    ),
    "heavy | window": expected(
        filter_nodes=VIEW_BESIDE_A_TEST,
        nodes=NOT_A_NODE_FILTER,
        edges="ab ad bc cc",
        updates="ab@6 ad@2 bc@3 cc@8",
    ),
    "abc | window": expected(
        filter_nodes=ONLY_TIME_AND_LAYER,
        nodes="a b c d",
        edges="ab ad bc cc",
        updates="ab@1 ab@6 ad@2 bc@10 bc@3 cc@8",
    ),
    "~(score & person)": expected(
        filter_nodes="c e", nodes="c d e", edges="cc", updates="cc@8"
    ),
    "~(score | window)": expected(
        filter_nodes="c e", nodes="c e", edges="cc", updates="cc@8"
    ),
    "~(score & window)": refused(everywhere=VIEW_BESIDE_A_TEST),
    "~score | ~window": expected(
        filter_nodes=VIEW_BESIDE_A_TEST,
        nodes="a b c d e",
        edges="ab bc cc",
        updates="ab@1 bc@10 cc@8",
    ),
    "~score & ~window": expected(
        filter_nodes="c e", nodes="c e", edges="cc", updates="cc@8"
    ),
    "~(heavy | window)": expected(
        filter_nodes="a b c e", nodes=NOT_A_NODE_FILTER, edges="bc", updates="bc@10"
    ),
    "~(window & work)": refused(everywhere=NOT_OF_TIME_AND_LAYER),
    "~(window | work)": refused(everywhere=OR_OF_TIME_AND_LAYER),
    "score & (person | window)": expected(
        filter_nodes=VIEW_BESIDE_A_TEST, nodes="a b", edges="ab", updates="ab@1 ab@6"
    ),
    "score | (person & window)": expected(
        filter_nodes=VIEW_BESIDE_A_TEST, nodes="a b", edges="ab", updates="ab@1 ab@6"
    ),
    "~(score & (person | heavy))": expected(
        filter_nodes="c e", nodes=NOT_A_NODE_FILTER, edges="cc", updates="cc@8"
    ),
    "(score | window) & heavy": expected(
        filter_nodes=VIEW_BESIDE_A_TEST,
        nodes=NOT_A_NODE_FILTER,
        edges="ab",
        updates="ab@6 bc@3",
    ),
    "~(~score & ~window)": refused(everywhere=VIEW_BESIDE_A_TEST),
    "score & ~(person | window)": expected(
        filter_nodes="", nodes="", edges="", updates=""
    ),
    "(window | work) & score": expected(
        filter_nodes=OR_OF_TIME_AND_LAYER, nodes="a b", edges="ab", updates="ab@6"
    ),
    "~(score | (person & heavy))": expected(
        filter_nodes="c e", nodes=NOT_A_NODE_FILTER, edges="cc", updates="cc@8"
    ),
    "(score & heavy) | (person & update)": expected(
        filter_nodes="a b", nodes=NOT_A_NODE_FILTER, edges="ab", updates="ab@6"
    ),
}

# How a pair of parts `a` and `b` combine. Each key is a form and the kinds of
# part it is filled with; the order of the two kinds does not matter.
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


REFUSED = object()


def _apply(graph, site, expr):
    try:
        return SITES[site](graph, expr)
    except Exception:
        return REFUSED


def test_every_filter_is_in_the_tables():
    pairs = {(form, *kinds) for form, *kinds in COMBINATIONS}
    for form in FORMS:
        if "{b}" in form:
            assert all(
                (form, *sorted((a, b), key=list(PARTS).index)) in pairs
                for a, b in product(PARTS, repeat=2)
            ), form
        else:
            assert all((form, kind) in pairs for kind in PARTS), form
    assert set(EXPECTED) == set(FILTERS)
    for name, row in EXPECTED.items():
        assert _refusal(row["edges[]"]) == _refusal(row["explode[]"]), name


@with_variants(build)
def test_each_filter_is_accepted_or_refused_where_the_table_says():
    def check(graph):
        for name, make in FILTERS.items():
            for site, refusal in _refusals(EXPECTED[name]).items():
                if refusal is None:
                    SITES[site](graph, make())
                else:
                    with pytest.raises(Exception, match=refusal.replace("|", r"\|")):
                        SITES[site](graph, make())

    return check


@with_variants(build, variants=["graph"])
def test_each_accepted_filter_keeps_what_the_table_says():
    def check(graph):
        for name, row in EXPECTED.items():
            for site, cell in row.items():
                if not isinstance(cell, Refusal):
                    got = " ".join(SITES[site](graph, FILTERS[name]()))
                    assert got == cell, f"{name} at {site}"

    return check


@with_variants(build)
def test_every_part_combines_as_the_table_says():
    def check(graph):
        wrong = []
        for (form, *kinds), refusals in COMBINATIONS.items():
            first, second = kinds if len(kinds) == 2 else (kinds[0], None)
            pairs = product(
                PARTS[first].items(),
                PARTS[second].items() if second else [(None, None)],
            )
            for (name_a, a), (name_b, b) in pairs:
                orders = [(a, b), (b, a)] if b else [(a, b)]
                for left, right in orders:
                    for site in SITES:
                        refusal = refusals[site]
                        try:
                            SITES[site](graph, FORMS[form](left, right))
                            got = None
                        except Exception as error:
                            got = str(error)
                        if (got is None) != (refusal is None) or (
                            refusal is not None and refusal not in got
                        ):
                            wrong.append((form, name_a, name_b, site, got))
        assert not wrong, wrong[:10]

    return check


def _negation_laws(a, b):
    return {
        "~(a & b) is ~a | ~b": (lambda: ~(a() & b()), lambda: ~a() | ~b()),
        "~(a | b) is ~a & ~b": (lambda: ~(a() | b()), lambda: ~a() & ~b()),
        "~~a is a": (lambda: ~~a(), a),
    }


def _assert_law_holds(graph, law, sides, sites):
    left, right = sides
    for site in sites:
        got_left, got_right = _apply(graph, site, left()), _apply(graph, site, right())
        if got_left is not REFUSED and got_right is not REFUSED:
            assert got_left == got_right, f"{law} at {site}"


TESTS = {"score": score, "person": person, "heavy": heavy}
VIEWS = {"window": window, "work": work}
FILTER_SITES = ("filter.nodes", "filter.edges")


@with_variants(build)
def test_negation_distributes_wherever_both_forms_are_accepted():
    """A view under `~` is the exception on a collection; see
    `test_a_negated_view_on_a_collection_asks_the_graph_the_negation_keeps`."""

    def check(graph):
        for a, b in product(TESTS.values(), repeat=2):
            for law, sides in _negation_laws(a, b).items():
                _assert_law_holds(graph, law, sides, SITES)
        for a, b in product([*TESTS.values(), *VIEWS.values()], repeat=2):
            for law, sides in _negation_laws(a, b).items():
                _assert_law_holds(graph, law, sides, FILTER_SITES)

    return check


@with_variants(build, variants=["graph"])
def test_negation_distributes_over_an_update_test():
    def check(graph):
        for b in [*TESTS.values(), update]:
            for law, sides in _negation_laws(update, b).items():
                _assert_law_holds(graph, law, sides, SITES)

    return check


@with_variants(build)
def test_and_distributes_over_or_at_every_site():
    def check(graph):
        for a, b, c in product([*TESTS.values(), *VIEWS.values()], repeat=3):
            sides = (
                lambda: a() & (b() | c()),
                lambda: (a() & b()) | (a() & c()),
            )
            _assert_law_holds(graph, "a & (b | c) is (a & b) | (a & c)", sides, SITES)

    return check


@with_variants(build)
def test_a_filtered_graph_keeps_the_edges_a_selection_keeps():
    """Without a view, `filter(f).edges`, `edges[f]` and the edges of `nodes.edges[f]` agree."""

    def check(graph):
        every = dict(TESTS)
        if isinstance(graph, Graph):
            every["update"] = update
        filters = [
            make
            for a, b in product(every.values(), repeat=2)
            for make in (
                lambda a=a, b=b: a() & b(),
                lambda a=a, b=b: a() | b(),
                lambda a=a: ~a(),
            )
        ]
        for make in filters:
            selected = edge_names(graph.edges[make()])
            assert edge_names(graph.filter(make()).edges) == selected
            nested = sorted(
                {
                    name
                    for edges in graph.nodes.edges[make()]
                    for name in edge_names(edges)
                }
            )
            assert nested == selected

    return check


@with_variants(build)
def test_a_view_and_a_view_is_one_view_on_filter_and_two_tests_on_a_collection():
    """window(2, 7) & latest() is the view of their overlap, which is empty; on a
    collection each is a test of existence, and every node that exists at the latest
    time and in the window passes both."""

    def check(graph):
        both = window() & GraphView.latest()
        assert node_names(graph.filter(both).nodes) == []
        expected = ["b", "c"] if isinstance(graph, Graph) else ["a", "b", "c", "d"]
        assert node_names(graph.nodes[both]) == expected

    return check


@with_variants(build)
def test_a_node_filter_in_a_window_can_drop_the_node_it_selects():
    """At time 6, a exists on the event graph only through a→b, and `name == a`
    hides b and with it a→b: selecting keeps a, filtering leaves no a. On the
    persistent graph a's own score is still alive at 6."""

    def check(graph):
        named_a = Node.name() == "a"
        assert node_names(graph.at(6).nodes[named_a]) == ["a"]
        expected = [] if isinstance(graph, Graph) else ["a"]
        assert node_names(graph.at(6).filter(named_a).nodes) == expected

    return check


@with_variants(build)
def test_a_term_under_a_node_set_view_reads_a_hidden_node_as_empty():
    """b is hidden by `exclude_nodes(["b"])`, so its degree there reads 0 and b passes."""

    def check(graph):
        isolated = Node.exclude_nodes(["b"]).degree() == 0
        assert node_names(graph.nodes[isolated]) == ["b", "e"]

    return check


@with_variants(build)
def test_filtering_an_entity_keeps_the_entity_itself():
    def check(graph):
        assert edge_names(graph.node("b").filter(Node.name() == "a").edges) == ["ab"]
        heavier_than_any = Edge.property("w") > 100
        assert update_names(
            graph.edge("a", "b").filter(heavier_than_any).explode()
        ) == [
            "ab@1",
            "ab@6",
        ]

    return check


@with_variants(build)
def test_a_node_test_and_its_negation_do_not_cover_every_edge():
    """`edges[score]` keeps edges whose ends both pass, `edges[~score]` edges whose
    ends both fail; a→d and b→c have one end of each."""

    def check(graph):
        assert edge_names(graph.edges[score()]) == ["ab"]
        assert edge_names(graph.edges[~score()]) == ["cc"]

    return check


@with_variants(build, variants=["graph"])
def test_and_of_update_tests_is_asked_of_each_update():
    """a→b has an update with w > 3 (at 6) and one before 5 (at 1), but no update
    that is both; b→c@3 is."""

    def check(graph):
        early = ExplodedEdge.window(0, 5).exists()
        assert edge_names(graph.edges[update()]) == ["ab", "bc", "cc"]
        assert edge_names(graph.edges[early]) == ["ab", "ad", "bc"]
        assert edge_names(graph.edges[update() & early]) == ["bc"]

    return check


@with_variants(build, variants=["graph"])
def test_an_edge_test_is_asked_of_each_update_on_explode_and_of_the_edge_on_filter():
    """a→b's latest w is 4, so the edge passes `w > 3` on `filter()` and both its
    updates stay; on `explode()[]` only the update at 6 passes."""

    def check(graph):
        assert update_names(graph.edges.explode()[heavy()]) == ["ab@6", "bc@3", "cc@8"]
        assert update_names(graph.filter(heavy()).edges.explode()) == [
            "ab@1",
            "ab@6",
            "cc@8",
        ]

    return check


@with_variants(build)
def test_a_negated_view_on_a_collection_asks_the_graph_the_negation_keeps():
    """`nodes[~(score | window)]` keeps the nodes of the graph `~score & ~window`
    keeps, and on the persistent graph that graph has no d: d exists only through
    a→d, which `~score` hides. `nodes[~score & ~window]` asks each test of d itself,
    and d passes both."""

    def check(graph):
        negated = node_names(graph.nodes[~(score() | window())])
        distributed = node_names(graph.nodes[~score() & ~window()])
        if isinstance(graph, Graph):
            assert negated == distributed == ["c", "e"]
        else:
            assert negated == ["c", "e"]
            assert distributed == ["c", "d", "e"]

    return check


@with_variants(build)
def test_a_negated_view_asks_what_exists_outside_it():
    """`nodes[~window]` keeps the nodes that exist outside the window, and
    `nodes[~Node.window(2, 7).exists()]` the nodes that do not exist inside it. a, b
    and c have updates on both sides, d only inside and e only outside. On the
    persistent graph d still exists after the window."""

    def check(graph):
        in_window = Node.window(2, 7).exists()
        every = ["a", "b", "c", "d", "e"]
        outside = ["a", "b", "c", "e"] if isinstance(graph, Graph) else every
        assert node_names(graph.nodes[~window()]) == outside
        assert node_names(graph.nodes[~in_window]) == ["e"]

    return check


@with_variants(build)
def test_each_reading_of_a_refused_negation_has_an_accepted_form():
    """`~(window | work)`, `~(window & work)` and `~(score & window)` are refused.
    Negating each view asks what exists outside it, and negating a test of existence
    asks what does not exist inside it. e has no layer, so it exists on work."""

    def check(graph):
        in_window = Node.window(2, 7).exists()
        on_work = Node.layer("work").exists()
        every = ["a", "b", "c", "d", "e"]
        outside = ["a", "b", "c", "e"] if isinstance(graph, Graph) else every

        assert node_names(graph.nodes[~window() & ~work()]) == outside
        assert node_names(graph.filter(~window() & ~work()).nodes) == outside
        assert node_names(graph.nodes[~(in_window | on_work)]) == []

        assert node_names(graph.nodes[~window() | ~work()]) == every
        assert node_names(graph.nodes[~(in_window & on_work)]) == ["d", "e"]

        assert node_names(graph.nodes[~score() | ~window()]) == every
        assert node_names(graph.nodes[~(score() & in_window)]) == ["c", "d", "e"]

    return check
