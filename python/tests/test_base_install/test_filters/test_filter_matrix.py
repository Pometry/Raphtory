"""How filters combine, at every place a filter is applied.

For each shape from `filter_matrix` at each site, this file checks whether it is
accepted or refused (`ACCEPTANCE`), what an accepted shape keeps (`KEPT`), and that
the negation and distribution laws hold wherever both sides are accepted.
`COMBINATIONS` gives the same answer for every kind of block, alone and in pairs,
so every test and view is checked at every site. The fixture is drawn in
`filter_matrix`.
"""

from itertools import product

import pytest
from raphtory import Graph

from filter_matrix import (
    BLOCKS,
    EDGE_SELECT,
    FILTER,
    NODE_SELECT,
    PLACE,
    SHAPES,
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

# What each shape does on `filter()`, on `nodes[]` and `neighbours[]`, and on
# `edges[]` and `explode()[]`: None where it is accepted, else the refusal.
ACCEPTANCE = {
    "score": (None, None, None),
    "heavy": (None, NOT_A_NODE_FILTER, None),
    "update": (None, NOT_A_NODE_FILTER, None),
    "window": (None, None, None),
    "abc": (None, None, None),
    "~score": (None, None, None),
    "~heavy": (None, NOT_A_NODE_FILTER, None),
    "~update": (None, NOT_A_NODE_FILTER, None),
    "~window": (None, None, None),
    "~abc": (ONLY_TIME_AND_LAYER, ONLY_TIME_AND_LAYER, ONLY_TIME_AND_LAYER),
    "score & person": (None, None, None),
    "score | person": (None, None, None),
    "score & heavy": (None, NOT_A_NODE_FILTER, None),
    "score | heavy": (None, NOT_A_NODE_FILTER, None),
    "score & update": (None, NOT_A_NODE_FILTER, None),
    "heavy & update": (None, NOT_A_NODE_FILTER, None),
    "heavy | update": (None, NOT_A_NODE_FILTER, None),
    "score & window": (None, None, None),
    "score | window": (VIEW_BESIDE_A_TEST, None, None),
    "window & work": (None, None, None),
    "window | work": (OR_OF_TIME_AND_LAYER, None, None),
    "heavy | window": (VIEW_BESIDE_A_TEST, NOT_A_NODE_FILTER, None),
    "abc | window": (ONLY_TIME_AND_LAYER, None, None),
    "~(score & person)": (None, None, None),
    "~(score | window)": (None, None, None),
    "~(score & window)": (VIEW_BESIDE_A_TEST, VIEW_BESIDE_A_TEST, VIEW_BESIDE_A_TEST),
    "~score | ~window": (VIEW_BESIDE_A_TEST, None, None),
    "~score & ~window": (None, None, None),
    "~(heavy | window)": (None, NOT_A_NODE_FILTER, None),
    "~(window & work)": (
        NOT_OF_TIME_AND_LAYER,
        NOT_OF_TIME_AND_LAYER,
        NOT_OF_TIME_AND_LAYER,
    ),
    "~(window | work)": (
        OR_OF_TIME_AND_LAYER,
        OR_OF_TIME_AND_LAYER,
        OR_OF_TIME_AND_LAYER,
    ),
    "score & (person | window)": (VIEW_BESIDE_A_TEST, None, None),
    "score | (person & window)": (VIEW_BESIDE_A_TEST, None, None),
    "~(score & (person | heavy))": (None, NOT_A_NODE_FILTER, None),
    "(score | window) & heavy": (VIEW_BESIDE_A_TEST, NOT_A_NODE_FILTER, None),
    "~(~score & ~window)": (VIEW_BESIDE_A_TEST, VIEW_BESIDE_A_TEST, VIEW_BESIDE_A_TEST),
    "score & ~(person | window)": (None, None, None),
    "(window | work) & score": (OR_OF_TIME_AND_LAYER, None, None),
    "~(score | (person & heavy))": (None, NOT_A_NODE_FILTER, None),
    "(score & heavy) | (person & update)": (None, NOT_A_NODE_FILTER, None),
}

# Which column of ACCEPTANCE and COMBINATIONS each site reads.
COLUMN = {site: (FILTER, NODE_SELECT, EDGE_SELECT).index(PLACE[site]) for site in SITES}

# How a pair of blocks `a` and `b` combine. Each key is a form and the kinds of
# block it is filled with; the order of the two kinds does not matter.
FORMS = {
    "{a}": lambda a, b: a(),
    "~{a}": lambda a, b: ~a(),
    "{a} & {b}": lambda a, b: a() & b(),
    "{a} | {b}": lambda a, b: a() | b(),
    "~({a} & {b})": lambda a, b: ~(a() & b()),
    "~({a} | {b})": lambda a, b: ~(a() | b()),
}

# What each form does with each kind of block on `filter()`, on `nodes[]` and
# `neighbours[]`, and on `edges[]` and `explode()[]`: None where it is accepted,
# else the refusal.
COMBINATIONS = {
    ("{a}", "node test"): (None, None, None),
    ("{a}", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("{a}", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a}", "time view"): (None, None, None),
    ("{a}", "layer view"): (None, None, None),
    ("{a}", "other view"): (None, None, None),
    ("~{a}", "node test"): (None, None, None),
    ("~{a}", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("~{a}", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~{a}", "time view"): (None, None, None),
    ("~{a}", "layer view"): (None, None, None),
    ("~{a}", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("{a} & {b}", "node test", "node test"): (None, None, None),
    ("{a} & {b}", "node test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "node test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "node test", "time view"): (None, None, None),
    ("{a} & {b}", "node test", "layer view"): (None, None, None),
    ("{a} & {b}", "node test", "other view"): (None, None, None),
    ("{a} & {b}", "edge test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "edge test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "edge test", "time view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "edge test", "layer view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "edge test", "other view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "update test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "update test", "time view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "update test", "layer view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "update test", "other view"): (None, NOT_A_NODE_FILTER, None),
    ("{a} & {b}", "time view", "time view"): (None, None, None),
    ("{a} & {b}", "time view", "layer view"): (None, None, None),
    ("{a} & {b}", "time view", "other view"): (None, None, None),
    ("{a} & {b}", "layer view", "layer view"): (None, None, None),
    ("{a} & {b}", "layer view", "other view"): (None, None, None),
    ("{a} & {b}", "other view", "other view"): (None, None, None),
    ("{a} | {b}", "node test", "node test"): (None, None, None),
    ("{a} | {b}", "node test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} | {b}", "node test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} | {b}", "node test", "time view"): (VIEW_BESIDE_A_TEST, None, None),
    ("{a} | {b}", "node test", "layer view"): (VIEW_BESIDE_A_TEST, None, None),
    ("{a} | {b}", "node test", "other view"): (VIEW_BESIDE_A_TEST, None, None),
    ("{a} | {b}", "edge test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} | {b}", "edge test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} | {b}", "edge test", "time view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "edge test", "layer view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "edge test", "other view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "update test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("{a} | {b}", "update test", "time view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "update test", "layer view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "update test", "other view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        None,
    ),
    ("{a} | {b}", "time view", "time view"): (None, None, None),
    ("{a} | {b}", "time view", "layer view"): (OR_OF_TIME_AND_LAYER, None, None),
    ("{a} | {b}", "time view", "other view"): (ONLY_TIME_AND_LAYER, None, None),
    ("{a} | {b}", "layer view", "layer view"): (None, None, None),
    ("{a} | {b}", "layer view", "other view"): (ONLY_TIME_AND_LAYER, None, None),
    ("{a} | {b}", "other view", "other view"): (ONLY_TIME_AND_LAYER, None, None),
    ("~({a} & {b})", "node test", "node test"): (None, None, None),
    ("~({a} & {b})", "node test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} & {b})", "node test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} & {b})", "node test", "time view"): (
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "node test", "layer view"): (
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "node test", "other view"): (
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "edge test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} & {b})", "edge test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} & {b})", "edge test", "time view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "edge test", "layer view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "edge test", "other view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} & {b})", "update test", "time view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "layer view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "update test", "other view"): (
        VIEW_BESIDE_A_TEST,
        NOT_A_NODE_FILTER,
        VIEW_BESIDE_A_TEST,
    ),
    ("~({a} & {b})", "time view", "time view"): (None, None, None),
    ("~({a} & {b})", "time view", "layer view"): (
        NOT_OF_TIME_AND_LAYER,
        NOT_OF_TIME_AND_LAYER,
        NOT_OF_TIME_AND_LAYER,
    ),
    ("~({a} & {b})", "time view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} & {b})", "layer view", "layer view"): (None, None, None),
    ("~({a} & {b})", "layer view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} & {b})", "other view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "node test", "node test"): (None, None, None),
    ("~({a} | {b})", "node test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "node test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "node test", "time view"): (None, None, None),
    ("~({a} | {b})", "node test", "layer view"): (None, None, None),
    ("~({a} | {b})", "node test", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "edge test", "edge test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "edge test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "edge test", "time view"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "edge test", "layer view"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "edge test", "other view"): (
        ONLY_TIME_AND_LAYER,
        NOT_A_NODE_FILTER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "update test", "update test"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "update test", "time view"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "update test", "layer view"): (None, NOT_A_NODE_FILTER, None),
    ("~({a} | {b})", "update test", "other view"): (
        ONLY_TIME_AND_LAYER,
        NOT_A_NODE_FILTER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "time view", "time view"): (None, None, None),
    ("~({a} | {b})", "time view", "layer view"): (
        OR_OF_TIME_AND_LAYER,
        OR_OF_TIME_AND_LAYER,
        OR_OF_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "time view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "layer view", "layer view"): (None, None, None),
    ("~({a} | {b})", "layer view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
    ("~({a} | {b})", "other view", "other view"): (
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
        ONLY_TIME_AND_LAYER,
    ),
}


# What each accepted shape keeps on the event graph, at `filter(f).nodes`,
# `nodes[f]`, `edges[f]` and `edges.explode()[f]`; None where it is refused.
# Node d exists only through a→d, so a filtered graph that hides a→d has no d.
# An edge test on `explode()[]` is asked of each update.
KEPT = {
    "score": ("a b", "a b", "ab", "ab@1 ab@6"),
    "heavy": ("a b c e", None, "ab cc", "ab@6 bc@3 cc@8"),
    "update": ("a b c e", None, "ab bc cc", "ab@6 bc@3 cc@8"),
    "window": ("a b c d", "a b c d", "ab ad bc", "ab@6 ad@2 bc@3"),
    "abc": ("a b c", "a b c", "ab bc cc", "ab@1 ab@6 bc@10 bc@3 cc@8"),
    "~score": ("c e", "c d e", "cc", "cc@8"),
    "~heavy": ("a b c d e", None, "ad bc", "ab@1 ad@2 bc@10"),
    "~update": ("a b c d e", None, "ab ad bc", "ab@1 ad@2 bc@10"),
    "~window": ("a b c e", "a b c e", "ab bc cc", "ab@1 bc@10 cc@8"),
    "score & person": ("a b", "a b", "ab", "ab@1 ab@6"),
    "score | person": ("a b", "a b", "ab", "ab@1 ab@6"),
    "score & heavy": ("a b", None, "ab", "ab@6"),
    "score | heavy": ("a b c e", None, "ab cc", "ab@1 ab@6 bc@3 cc@8"),
    "score & update": ("a b", None, "ab", "ab@6"),
    "heavy & update": ("a b c e", None, "ab cc", "ab@6 bc@3 cc@8"),
    "heavy | update": ("a b c e", None, "ab bc cc", "ab@6 bc@3 cc@8"),
    "score & window": ("a b", "a b", "ab", "ab@6"),
    "score | window": (None, "a b c d", "ab ad bc", "ab@1 ab@6 ad@2 bc@3"),
    "window & work": ("a b c", "a b c", "ab bc", "ab@6 bc@3"),
    "window | work": (None, "a b c d e", "ab ad bc", "ab@6 ad@2 bc@3"),
    "heavy | window": (None, None, "ab ad bc cc", "ab@6 ad@2 bc@3 cc@8"),
    "abc | window": (
        None,
        "a b c d",
        "ab ad bc cc",
        "ab@1 ab@6 ad@2 bc@10 bc@3 cc@8",
    ),
    "~(score & person)": ("c e", "c d e", "cc", "cc@8"),
    "~(score | window)": ("c e", "c e", "cc", "cc@8"),
    "~score | ~window": (None, "a b c d e", "ab bc cc", "ab@1 bc@10 cc@8"),
    "~score & ~window": ("c e", "c e", "cc", "cc@8"),
    "~(heavy | window)": ("a b c e", None, "bc", "bc@10"),
    "score & (person | window)": (None, "a b", "ab", "ab@1 ab@6"),
    "score | (person & window)": (None, "a b", "ab", "ab@1 ab@6"),
    "~(score & (person | heavy))": ("c e", None, "cc", "cc@8"),
    "(score | window) & heavy": (None, None, "ab", "ab@6 bc@3"),
    "score & ~(person | window)": ("", "", "", ""),
    "(window | work) & score": (None, "a b", "ab", "ab@6"),
    "~(score | (person & heavy))": ("c e", None, "cc", "cc@8"),
    "(score & heavy) | (person & update)": ("a b", None, "ab", "ab@6"),
}

REFUSED = object()


def _apply(graph, site, expr):
    try:
        return SITES[site](graph, expr)
    except Exception:
        return REFUSED


def test_every_shape_is_in_the_tables():
    assert set(PLACE) == set(SITES)
    pairs = {(form, *kinds) for form, *kinds in COMBINATIONS}
    for form in FORMS:
        if "{b}" in form:
            assert all(
                (form, *sorted((a, b), key=list(BLOCKS).index)) in pairs
                for a, b in product(BLOCKS, repeat=2)
            ), form
        else:
            assert all((form, kind) in pairs for kind in BLOCKS), form
    assert set(ACCEPTANCE) == set(SHAPES)
    assert {
        name for name, row in ACCEPTANCE.items() if any(r is None for r in row)
    } == set(KEPT)


@with_variants(build)
def test_each_shape_is_accepted_or_refused_where_the_table_says():
    def check(graph):
        for (name, make), site in product(SHAPES.items(), SITES):
            refusal = ACCEPTANCE[name][COLUMN[site]]
            if refusal is None:
                SITES[site](graph, make())
            else:
                with pytest.raises(Exception, match=refusal.replace("|", r"\|")):
                    SITES[site](graph, make())

    return check


@with_variants(build, variants=["graph"])
def test_each_accepted_shape_keeps_what_the_table_says():
    def check(graph):
        for name, row in KEPT.items():
            for site, want in zip(
                ("filter.nodes", "nodes[]", "edges[]", "explode[]"), row
            ):
                if want is not None:
                    got = " ".join(SITES[site](graph, SHAPES[name]()))
                    assert got == want, f"{name} at {site}"

    return check


@with_variants(build)
def test_every_block_combines_as_the_table_says():
    def check(graph):
        wrong = []
        for (form, *kinds), refusals in COMBINATIONS.items():
            first, second = kinds if len(kinds) == 2 else (kinds[0], None)
            pairs = product(
                BLOCKS[first].items(),
                BLOCKS[second].items() if second else [(None, None)],
            )
            for (name_a, a), (name_b, b) in pairs:
                orders = [(a, b), (b, a)] if b else [(a, b)]
                for left, right in orders:
                    for site in SITES:
                        refusal = refusals[COLUMN[site]]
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
        shapes = [
            make
            for a, b in product(every.values(), repeat=2)
            for make in (
                lambda a=a, b=b: a() & b(),
                lambda a=a, b=b: a() | b(),
                lambda a=a: ~a(),
            )
        ]
        for make in shapes:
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
