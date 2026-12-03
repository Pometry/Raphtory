import tempfile

import pandas
import pytest
from raphtory import Graph, algorithms, graph_loader
from numpy.linalg import norm
import math
import numpy as np


def gen_graph():
    g = Graph()
    g.add_edge(10, 1, 3, {})
    g.add_edge(11, 1, 2, {})
    g.add_edge(12, 1, 2, {})
    g.add_edge(9, 1, 2, {})
    g.add_edge(12, 2, 4, {})
    g.add_edge(13, 2, 5, {})
    g.add_edge(14, 5, 5, {})
    g.add_edge(14, 5, 4, {})
    g.add_edge(5, 4, 6, {})
    g.add_edge(15, 4, 7, {})
    g.add_edge(10, 4, 7, {})
    g.add_edge(11, 4, 7, {})
    g.add_edge(10, 5, 8, {})
    return g


def test_local_clustering_coefficient():
    g = gen_graph()
    expected = {
        "1": 0.0,
        "2": 0.3333333333333333,
        "3": 0.0,
        "4": 0.16666666666666666,
        "5": 0.3333333333333333,
        "6": 0.0,
        "7": 0.0,
        "8": 0.0,
    }

    actual = {
        str(i): algorithms.local_clustering_coefficient(g, g.node(i))
        for i in range(1, 9)
    }
    assert actual == expected
    expected = {k: {"lcc": v} for k, v in expected.items()}
    actual = algorithms.local_clustering_coefficient_batch(g, list(range(1, 9)))
    assert actual == expected


def test_connected_components():
    g = gen_graph()
    actual = algorithms.weakly_connected_components(g)
    c = actual[1]
    expected = {1: c, 2: c, 3: c, 4: c, 5: c, 6: c, 7: c, 8: c}
    assert actual == expected
    with tempfile.NamedTemporaryFile() as f:
        f.close()
        actual.to_parquet(f.name)
        df = pandas.read_parquet(f.name)
        print(df)
        assert dict(zip(df["id"], df["component_id"])) == {
            str(n): c["component_id"] for n, c in expected.items()
        }


def test_largest_connected_component():
    g = gen_graph()
    actual = g.largest_connected_component()
    expected = ["1", "2", "3", "4", "5", "6", "7", "8"]
    for node in expected:
        assert actual.has_node(node)


def test_in_components():
    g = gen_graph()
    actual = algorithms.in_components(g)
    expected = {
        1: [],
        2: [1],
        3: [1],
        4: [1, 2, 5],
        5: [1, 2, 5],
        6: [1, 2, 4, 5],
        7: [1, 2, 4, 5],
        8: [1, 2, 5],
    }
    actual = {
        i: sorted(actual[i]["in_components"].id.collect()) for i in expected.keys()
    }
    assert actual == expected


def test_in_component():
    g = Graph()
    g.add_edge(1, 1, 2)
    g.add_edge(2, 1, 3)
    g.add_edge(3, 3, 4)
    g.add_edge(4, 4, 5)
    g.add_edge(5, 3, 6)
    g.add_edge(6, 7, 3)

    actual = algorithms.in_component(g.node(3))
    correct = [g.node(7), g.node(1)]
    assert set(actual.nodes()) == set(correct)
    actual = algorithms.in_component(g.node(3).window(1, 6))
    correct = [g.node(1)]
    assert set(actual.nodes()) == set(correct)


def test_out_components():
    g = gen_graph()
    actual = algorithms.out_components(g)
    expected = {
        "1": [2, 3, 4, 5, 6, 7, 8],
        "2": [4, 5, 6, 7, 8],
        "3": [],
        "4": [6, 7],
        "5": [4, 5, 6, 7, 8],
        "6": [],
        "7": [],
        "8": [],
    }
    actual = {
        i: sorted(actual[i]["out_components"].id.collect()) for i in expected.keys()
    }
    assert actual == expected


def test_out_component():
    g = Graph()
    g.add_edge(1, 1, 2)
    g.add_edge(2, 1, 3)
    g.add_edge(3, 3, 4)
    g.add_edge(4, 4, 5)
    g.add_edge(5, 3, 6)
    g.add_edge(6, 7, 3)

    actual = algorithms.out_component(g.node(3))
    correct = [g.node(4), g.node(5), g.node(6)]
    assert set(actual.nodes()) == set(correct)
    actual = algorithms.out_component(g.node(4).at(4))
    correct = [g.node(5)]
    assert set(actual.nodes()) == set(correct)


def test_empty_algo():
    g = Graph()
    assert algorithms.weakly_connected_components(g) == {}
    assert algorithms.pagerank(g, 20) == {}


def test_algo_result_windowed_graph():
    g = Graph()
    g.add_edge(0, 1, 2, {})
    g.add_edge(1, 1, 2, {})
    g.add_edge(2, 3, 4, {})
    g.add_edge(3, 5, 6, {})
    g.add_edge(10, 10, 11, {})

    res_full_graph = algorithms.weakly_connected_components(g)
    c1 = res_full_graph[1]
    c3 = res_full_graph[3]
    c5 = res_full_graph[5]
    c10 = res_full_graph[10]
    expected_full_graph = {
        1: c1,
        2: c1,
        3: c3,
        4: c3,
        5: c5,
        6: c5,
        10: c10,
        11: c10,
    }

    res_full_graph = {i: res_full_graph[i] for i in expected_full_graph.keys()}
    assert res_full_graph == expected_full_graph

    g_window = g.window(0, 2)
    res_window = algorithms.weakly_connected_components(g_window)
    expected_window = {1: res_window[1], 2: res_window[1]}
    assert {i: res_window[i] for i in expected_window.keys()} == expected_window

    g_window = g.window(2, 3)
    res_window = algorithms.weakly_connected_components(g_window)
    expected_window = {3: res_window[3], 4: res_window[3]}
    assert {i: res_window[i] for i in expected_window.keys()} == expected_window


def test_algo_result_layered_graph():
    g = Graph()
    g.add_edge(0, 1, 2, {}, layer="ZERO-TWO")
    g.add_edge(1, 1, 3, {}, layer="ZERO-TWO")
    g.add_edge(2, 4, 5, {}, layer="ZERO-TWO")
    g.add_edge(3, 6, 7, {}, layer="THREE-FIVE")
    g.add_edge(4, 8, 9, {}, layer="THREE-FIVE")

    g_layer_zero_two = g.layer("ZERO-TWO")
    g_layer_three_five = g.layer("THREE-FIVE")

    res_zero_two = algorithms.weakly_connected_components(g_layer_zero_two)
    c1 = res_zero_two[1]
    c2 = res_zero_two[4]
    expected = {
        1: c1,
        2: c1,
        3: c1,
        4: c2,
        5: c2,
    }
    result = {i: res_zero_two[i] for i in expected.keys()}
    assert result == expected

    res_three_five = algorithms.weakly_connected_components(g_layer_three_five)
    c6 = res_three_five[6]
    c7 = res_three_five[8]
    expected = {
        6: c6,
        7: c6,
        8: c7,
        9: c7,
    }
    result = {i: res_three_five[i] for i in expected.keys()}
    assert result == expected


def test_algo_result_window_and_layered_graph():
    g = Graph()
    g.add_edge(0, 1, 2, {}, layer="ZERO-TWO")
    g.add_edge(1, 1, 3, {}, layer="ZERO-TWO")
    g.add_edge(2, 4, 5, {}, layer="ZERO-TWO")
    g.add_edge(3, 6, 7, {}, layer="THREE-FIVE")
    g.add_edge(4, 8, 9, {}, layer="THREE-FIVE")

    g_layer_zero_two = g.window(0, 1).layer("ZERO-TWO")
    g_layer_three_five = g.window(4, 5).layer("THREE-FIVE")

    res_zero_two = algorithms.weakly_connected_components(g_layer_zero_two)
    c = res_zero_two[1]
    expected = {1: c, 2: c}
    result = {i: res_zero_two[i] for i in expected.keys()}
    assert result == expected

    res_three_five = algorithms.weakly_connected_components(g_layer_three_five)
    c = res_three_five[8]
    expected = {8: c, 9: c}
    result = {i: res_three_five[i] for i in expected.keys()}
    assert result == expected


def test_algo_result():
    g = gen_graph()

    actual = algorithms.weakly_connected_components(g)
    c = actual[1]
    expected = {"1": c, "2": c, "3": c, "4": c, "5": c, "6": c, "7": c, "8": c}
    result = {i: actual[i] for i in expected.keys()}
    assert result == expected
    assert actual.get("not a node") is None

    expected_array = [
        (g.node("1"), c),
        (g.node("2"), c),
        (g.node("3"), c),
        (g.node("4"), c),
        (g.node("5"), c),
        (g.node("6"), c),
        (g.node("7"), c),
        (g.node("8"), c),
    ]

    sorted_actual = sorted(list(actual.items()), key=lambda x: x[0])

    assert sorted_actual == expected_array

    # assert sorted(actual.top_k(8).items()) == expected_array
    # assert len(actual.groups()[0][1]) == 8
    # assert type(actual.to_df()) == pandas.core.frame.DataFrame
    # df = actual.sorted_by_id().to_df()
    # expected_result = pd.DataFrame({"node": list(range(1, 9)), "value": [c] * 8})
    # assert df.equals(expected_result)
    # Algo Str u64
    actual = algorithms.weakly_connected_components(g)
    c = actual[1]
    expected = {
        "1": c,
        "2": c,
        "3": c,
        "4": c,
        "5": c,
        "6": c,
        "7": c,
        "8": c,
    }
    result = {i: actual[i] for i in expected.keys()}
    assert result == expected
    # algo str f64
    actual = algorithms.pagerank(g)
    expected = {
        "1": 0.07209850165402759,
        "2": 0.10274080842110422,
        "3": 0.10274080842110422,
        "4": 0.1615298183542792,
        "5": 0.1615298183542792,
        "6": 0.14074777909144864,
        "7": 0.14074777909144864,
        "8": 0.11786468661230831,
    }
    result = {i: actual[i]["pagerank_score"] for i in expected.keys()}
    assert result == expected
    assert actual.get("Not a node") is None
    # assert len(actual.to_df()) == 8
    # algo str vector
    actual = algorithms.temporally_reachable_nodes(g, 20, 11, [1, 2], [4, 5])
    expected = {
        1: [(11, "start")],
        3: [],
        2: [(11, "1"), (11, "start"), (12, "1")],
        4: [(12, "2")],
        5: [(13, "2")],
        6: [],
        7: [],
        8: [],
    }
    result = {}
    for i in expected.keys():
        if actual[i]["reachable_nodes"] is None:
            result[i] = []
        else:
            result[i] = [tuple(v.values()) for v in actual[i]["reachable_nodes"]]
    assert result == expected
    # print(actual.to_df())


def test_page_rank():
    g = gen_graph()
    actual = algorithms.pagerank(g)
    expected = {
        "1": 0.07209850165402759,
        "2": 0.10274080842110422,
        "3": 0.10274080842110422,
        "4": 0.1615298183542792,
        "5": 0.1615298183542792,
        "6": 0.14074777909144864,
        "7": 0.14074777909144864,
        "8": 0.11786468661230831,
    }
    result = {i: actual[i]["pagerank_score"] for i in expected.keys()}
    assert result == expected


def test_weighted_page_rank():
    g = Graph()
    g.add_edge(0, 1, 2, {"weight": 0.37})
    g.add_edge(0, 1, 3, {"weight": 4.2})
    g.add_edge(0, 2, 1, {"weight": 0.9})
    g.add_edge(0, 2, 4, {"weight": 1.7})
    g.add_edge(0, 3, 1, {"weight": 2.6})
    g.add_edge(0, 3, 2, {"weight": 0.05})
    g.add_edge(0, 4, 3, {"weight": 3.3})
    g.add_edge(0, 4, 1, {"weight": 0.8})

    actual = algorithms.pagerank(g, iter_count=1000, max_diff=1e-10, weight="weight")
    for node, expected in [
        ("1", 0.42499),
        ("2", 0.07353),
        ("3", 0.42311),
        ("4", 0.07837),
    ]:
        assert (
            abs(actual[node]["pagerank_score"] - expected) < 1e-5
        ), f"node {node}: {actual[node]} != {expected}"


def test_weighted_page_rank_none_matches_unweighted():
    g = Graph()
    g.add_edge(0, 1, 2, {"weight": 1.0})
    g.add_edge(0, 1, 4, {"weight": 1.0})
    g.add_edge(0, 2, 3, {"weight": 1.0})
    g.add_edge(0, 3, 1, {"weight": 1.0})
    g.add_edge(0, 4, 1, {"weight": 1.0})

    unweighted = algorithms.pagerank(g, iter_count=1000)
    weighted = algorithms.pagerank(g, iter_count=1000, weight="weight")
    for node in ["1", "2", "3", "4"]:
        assert (
            abs(unweighted[node]["pagerank_score"] - weighted[node]["pagerank_score"])
            < 1e-5
        ), f"node {node} differs"


def test_temporal_reachability():
    g = gen_graph()

    actual = algorithms.temporally_reachable_nodes(g, 20, 11, [1, 2], [4, 5])
    expected = {
        "1": [(11, "start")],
        "2": [
            (11, "1"),
            (11, "start"),
            (12, "1"),
        ],
        "3": [],
        "4": [(12, "2")],
        "5": [(13, "2")],
        "6": [],
        "7": [],
        "8": [],
    }
    result = {}
    for i in expected.keys():
        if actual[i]["reachable_nodes"] is None:
            result[i] = []
        else:
            result[i] = [tuple(v.values()) for v in actual[i]["reachable_nodes"]]
    assert result == expected


def test_degree_centrality():
    from raphtory import Graph
    from raphtory.algorithms import degree_centrality

    g = Graph()
    g.add_edge(0, 1, 2, {})
    g.add_edge(0, 1, 3, {})
    g.add_edge(0, 1, 4, {})
    g.add_edge(0, 2, 3, {})
    g.add_edge(0, 2, 4, {})
    actual = degree_centrality(g)
    expected = {
        "1": {"degree_centrality": 1.0},
        "2": {"degree_centrality": 1.0},
        "3": {"degree_centrality": 2 / 3},
        "4": {"degree_centrality": 2 / 3},
    }
    assert actual == expected


def test_max_min_degree():
    from raphtory import Graph
    from raphtory.algorithms import max_degree, min_degree

    g = Graph()
    g.add_edge(0, 0, 1, {})
    g.add_edge(0, 0, 2, {})
    g.add_edge(0, 0, 3, {})
    g.add_edge(0, 1, 2, {})
    g.add_edge(0, 1, 3, {})
    assert max_degree(g) == 3
    assert min_degree(g) == 2


def test_single_source_shortest_path():
    from raphtory import Graph
    from raphtory.algorithms import single_source_shortest_path

    g = Graph()
    g.add_edge(0, 1, 2, {})
    g.add_edge(0, 2, 3, {})
    g.add_edge(0, 3, 4, {})
    g.add_edge(0, 1, 4, {})
    g.add_edge(0, 2, 4, {})
    res_one = single_source_shortest_path(g, 1, 1)
    res_two = single_source_shortest_path(g, 1, 2)
    expected = {
        "1": ["1"],
        "2": ["1", "2"],
        "4": ["1", "4"],
    }
    result = {i: res_one[i]["path"] for i in expected.keys()}
    assert result == expected
    expected = {"1": ["1"], "2": ["1", "2"], "3": ["1", "2", "3"], "4": ["1", "4"]}
    result = {i: res_two[i]["path"] for i in expected.keys()}
    assert result == expected
    """
    assert (
        res_two == {"1": ["1"], "2": ["1", "2"], "3": ["1", "2", "3"], "4": ["1", "4"]}
    ) or (
        res_two == {"1": ["1"], "3": ["1", "4", "3"], "2": ["1", "2"], "4": ["1", "4"]}
    )"""


def test_dijsktra_shortest_paths():
    from raphtory import Graph
    from raphtory.algorithms import dijkstra_single_source_shortest_paths

    g = Graph()
    g.add_edge(0, "A", "B", {"weight": 4.0})
    g.add_edge(1, "A", "C", {"weight": 4.0})
    g.add_edge(2, "B", "C", {"weight": 2.0})
    g.add_edge(3, "C", "D", {"weight": 3.0})
    g.add_edge(4, "C", "E", {"weight": 1.0})
    g.add_edge(5, "C", "F", {"weight": 6.0})
    g.add_edge(6, "D", "F", {"weight": 2.0})
    g.add_edge(7, "E", "F", {"weight": 3.0})
    res_one = dijkstra_single_source_shortest_paths(g, "A", ["F"])
    res_two = dijkstra_single_source_shortest_paths(g, "B", ["D", "E", "F"])
    assert res_one.get("F")["distance"] == 8.0
    assert res_one.get("F")["path"].name == ["A", "C", "E", "F"]
    assert res_two.get("D")["distance"] == 5.0
    assert res_two.get("F")["distance"] == 6.0
    assert res_two.get("D")["path"].name == ["B", "C", "D"]
    assert res_two.get("F")["path"].name == ["B", "C", "E", "F"]

    with pytest.raises(Exception) as excinfo:
        dijkstra_single_source_shortest_paths(g, "HH", ["F"])
    assert "Node HH does not exist" in str(excinfo.value)

    with pytest.raises(Exception) as excinfo:
        dijkstra_single_source_shortest_paths(g, "A", ["F"], weight="NO")
    assert "Property NO does not exist" in str(excinfo.value)


def test_betweenness_centrality():
    from raphtory import Graph
    from raphtory.algorithms import betweenness_centrality

    g = Graph()
    edges = [
        (0, 1),
        (0, 2),
        (0, 3),
        (1, 2),
        (1, 3),
        (1, 4),
        (2, 3),
        (2, 4),
        (2, 5),
        (3, 2),
        (3, 1),
        (3, 3),
    ]
    for e in edges:
        g.add_edge(0, e[0], e[1], {})

    res = betweenness_centrality(g, normalized=False)
    expected = {
        "0": 0.0,
        "1": 1.0,
        "2": 4.0,
        "3": 1.0,
        "4": 0.0,
        "5": 0.0,
    }
    result = {i: res[i]["betweenness_centrality"] for i in expected.keys()}
    assert result == expected

    res = betweenness_centrality(g, normalized=True)
    expected = {"0": 0.0, "1": 0.05, "2": 0.2, "3": 0.05, "4": 0.0, "5": 0.0}
    result = {i: res[i]["betweenness_centrality"] for i in expected.keys()}
    assert result == expected


def test_hits_algorithm():
    g = graph_loader.lotr_graph()
    expected = {
        "hub_score": 0.0035840950440615416,
        "auth_score": 0.007476256228983402,
    }
    actual = algorithms.hits(g).get("Aldor")
    assert all(
        math.isclose(actual[key], e, rel_tol=1e-6) for key, e in expected.items()
    )


def test_balance_algorithm():
    g = Graph()
    edges_str = [
        ("1", "2", 10.0, 1),
        ("1", "4", 20.0, 2),
        ("2", "3", 5.0, 3),
        ("3", "2", 2.0, 4),
        ("3", "1", 1.0, 5),
        ("4", "3", 10.0, 6),
        ("4", "1", 5.0, 7),
        ("1", "5", 2.0, 8),
    ]
    for src, dst, val, time in edges_str:
        g.add_edge(time, src, dst, {"value_dec": val})
    actual = algorithms.balance(g, "value_dec", "both")
    print(actual)
    expected = {"1": -26.0, "2": 7.0, "3": 12.0, "4": 5.0, "5": 2.0}
    result = {i: actual[i]["balance"] for i in expected.keys()}
    assert result == expected

    actual = algorithms.balance(g, "value_dec", "in")
    expected = {"1": 6.0, "2": 12.0, "3": 15.0, "4": 20.0, "5": 2.0}
    result = {i: actual[i]["balance"] for i in expected.keys()}
    assert result == expected

    actual = algorithms.balance(g, "value_dec", "out")
    expected = {"1": -32.0, "2": -5.0, "3": -3.0, "4": -15.0, "5": 0.0}
    result = {i: actual[i]["balance"] for i in expected.keys()}
    assert result == expected


def test_balance_uses_decimal_weights_by_value():
    """Regression: a `Decimal` edge weight must be summed by its value, not treated as missing.
    Before `Prop::as_f64` handled `Decimal`, `balance`'s `.as_f64().unwrap_or(1.0)` dropped every
    Decimal weight to `1.0` (so `a` below would read `-2.0`, `b`/`c` `1.0`)."""
    from decimal import Decimal

    from raphtory import Prop

    g = Graph()
    g.add_edge(0, "a", "b", {"w": Prop.decimal(Decimal("2.5"))})
    g.add_edge(0, "a", "c", {"w": Prop.decimal(Decimal("4.0"))})

    out = algorithms.balance(g, "w", "out")
    assert (
        out["a"]["balance"] == -6.5
    )  # -(2.5 + 4.0), not the -2.0 of a 1.0-per-edge fallback

    inn = algorithms.balance(g, "w", "in")
    assert inn["b"]["balance"] == 2.5
    assert inn["c"]["balance"] == 4.0


def test_pagerank_uses_decimal_weights_by_value():
    """Regression: Decimal edge weights must count in weighted pagerank. Before `Prop::as_f64`
    handled `Decimal`, `.as_f64().unwrap_or(1.0)` dropped them to 1.0 — i.e. silently unweighted.
    """
    from decimal import Decimal

    from raphtory import Prop

    def build(wctor):
        g = Graph()
        g.add_edge(0, "a", "b", {"w": wctor(1)})
        g.add_edge(0, "a", "c", {"w": wctor(9)})  # heavy edge skews score toward c
        g.add_edge(0, "b", "a", {"w": wctor(1)})
        g.add_edge(0, "c", "a", {"w": wctor(1)})
        return g

    dec = algorithms.pagerank(build(lambda x: Prop.decimal(Decimal(x))), weight="w")
    flt = algorithms.pagerank(build(lambda x: Prop.f64(float(x))), weight="w")
    unw = algorithms.pagerank(build(lambda x: Prop.decimal(Decimal(x))))  # weight=None

    def score(res, n):
        return res[n]["pagerank_score"]

    # Decimal weights produce exactly the float-weighted result (both read via as_f64) ...
    for n in ("a", "b", "c"):
        assert score(dec, n) == score(flt, n), n
    # ... and genuinely differ from unweighted, so the weights are actually being applied.
    assert score(dec, "b") != score(unw, "b")
    assert score(dec, "c") != score(unw, "c")


def test_label_propagation_algorithm():
    g = Graph()
    edges_str = [
        (1, "R1", "R2"),
        (1, "R1", "R3"),
        (1, "R2", "R3"),
        (1, "R3", "G"),
        (1, "G", "B1"),
        (1, "G", "B3"),
        (1, "B1", "B2"),
        (1, "B2", "B3"),
        (1, "B2", "B4"),
        (1, "B3", "B4"),
        (1, "B3", "B5"),
        (1, "B4", "B5"),
    ]
    for time, src, dst in edges_str:
        g.add_edge(time, src, dst)
    labels = algorithms.label_propagation(g, 10, 3)
    print(labels.groups(["community_id"]))
    groups = sorted(sorted(v.id) for _, v in labels.groups(["community_id"]))
    expected = [["B1", "B2", "B3", "B4", "B5", "G"], ["R1", "R2", "R3"]]
    assert groups == expected


def test_louvain_reads_an_integer_weight_and_defaults_a_missing_one():
    g = Graph()
    g.add_edge(1, "a", "b", properties={"w": 3})
    g.add_edge(1, "b", "c")
    result = algorithms.louvain(g, weight_prop="w", rng_seed=1)
    assert sorted(node.name for node in result.nodes()) == ["a", "b", "c"]


def test_louvain_raises_on_a_weight_no_edge_has():
    g = Graph()
    g.add_edge(1, "a", "b")
    with pytest.raises(Exception, match="absent"):
        algorithms.louvain(g, weight_prop="absent")


def test_k_core():
    graph = Graph()

    edges = [
        (1, 2, 1),
        (1, 3, 2),
        (1, 4, 3),
        (3, 1, 4),
        (3, 4, 5),
        (3, 5, 6),
        (4, 5, 7),
        (5, 6, 8),
        (5, 8, 9),
        (7, 5, 10),
        (8, 5, 11),
        (1, 9, 12),
        (9, 1, 13),
        (6, 3, 14),
        (4, 8, 15),
        (8, 3, 16),
        (5, 10, 17),
        (10, 5, 18),
        (10, 8, 19),
        (1, 11, 20),
        (11, 1, 21),
        (9, 11, 22),
        (11, 9, 23),
    ]

    for src, dst, ts in edges:
        graph.add_edge(ts, src, dst)

    result = algorithms.k_core(graph, 2, 100)
    result = sorted([node.id for node in result])
    result = [str(n_id) for n_id in result]
    actual = ["1", "3", "4", "5", "6", "8", "9", "10", "11"]

    assert result == actual


def test_temporal_SEIR():
    g = Graph()
    g.add_edge(1, 1, 2)
    g.add_edge(2, 2, 3)
    g.add_edge(3, 3, 4)
    g.add_edge(4, 4, 5)
    # Should be seeded with 2 vertices
    res = algorithms.temporal_SEIR(g, 2, 1.0, 0, rng_seed=1)

    seeded = [v for v in res.values() if v["infected"] == 0]
    assert len(seeded) == 2

    res = algorithms.temporal_SEIR(g, [1], 1.0, 0, rng_seed=1)
    sorted_actual = sorted(list(res.items()), key=lambda x: x[0])
    for i, (n, v) in enumerate(sorted_actual):
        assert n == g.node(i + 1)
        assert v["infected"] == i


##########
def test_nodestate_merge():
    from raphtory.algorithms import degree_centrality, pagerank

    g = Graph()

    """
    g.add_edge(0, 1, 2, {})
    g.add_edge(0, 1, 3, {})
    g.add_edge(0, 1, 4, {}) 
    g.add_edge(0, 2, 3, {})
    g.add_edge(0, 2, 4, {})
    """
    import gc
    import time

    N = 1_000

    print("start graph gen")
    now = time.time()
    add = g.add_edge
    gc.disable()
    try:
        for i in range(N):
            add(0, i, i + 1)
    finally:
        gc.enable()

    print(f"finished graph gen in: {time.time() - now}")
    algo_time = time.time()
    now = time.time()
    sg = g.subgraph(list(range(1, 200)))
    r1 = degree_centrality(g)
    print(f"finished degree centrality in: {time.time() - now}")
    now = time.time()
    r2 = pagerank(sg)
    print(f"finished pagerank in: {time.time() - now}")
    print(f"finished algos in: {time.time() - algo_time}")
    now = time.time()

    print()
    print(
        len(
            r2.merge(
                r1,
                "left",
                "left",
                {"pagerank_score": "left", "degree_centrality": "right"},
            )
        )
    )
    print(f"finished right merge in: {time.time() - now}")
    now = time.time()
    print(len(r1.merge(r2, "left", "left", {"pagerank_score": "right"})))
    print(f"finished left merge in: {time.time() - now}")


def _path_graph():
    g = Graph()
    for t, (src, dst) in enumerate([(1, 2), (2, 3), (3, 4)]):
        g.add_edge(t, src, dst)
    return g


def test_nodestate_merge_union_of_whole_graph_states():
    g = _path_graph()
    pr = algorithms.pagerank(g)
    dc = algorithms.degree_centrality(g)

    union = pr.merge(dc, index_merge_priority="union")
    assert len(union) == 4
    for node in [1, 2, 3, 4]:
        assert union.get(node) == {
            "pagerank_score": pr.get(node)["pagerank_score"],
            "degree_centrality": dc.get(node)["degree_centrality"],
        }
    repr(union)


def test_nodestate_merge_keeps_the_other_sides_columns():
    g = _path_graph()
    dc = algorithms.degree_centrality(g)
    pr = algorithms.pagerank(g)
    pr_sub = algorithms.pagerank(g.subgraph([1, 2]))

    for priority in ["left", "right"]:
        merged = dc.merge(pr, default_column_merge_priority=priority)
        assert sorted(merged.get(1)) == ["degree_centrality", "pagerank_score"]

    # a column both sides have is taken from the prioritised side
    assert pr.merge(pr_sub, default_column_merge_priority="right").get(1) == pr_sub.get(
        1
    )
    assert pr.merge(pr_sub, default_column_merge_priority="left").get(1) == pr.get(1)


def test_nodestate_merge_excluding_every_column_is_refused():
    g = _path_graph()
    pr = algorithms.pagerank(g)

    with pytest.raises(Exception, match="merge keeps no columns"):
        pr.merge(pr, default_column_merge_priority="exclude")
    with pytest.raises(Exception, match="merge keeps no columns"):
        pr.merge(pr, column_merge_priority_map={"pagerank_score": "exclude"})


def test_nodestate_top_k_default_direction():
    g = _path_graph()
    pr = algorithms.pagerank(g)
    by_score = sorted(pr.items(), key=lambda item: item[1]["pagerank_score"])
    smallest = [node.id for node, _ in by_score[:2]]
    largest = [node.id for node, _ in by_score[::-1][:2]]

    assert [n.id for n in pr.top_k({"pagerank_score": None}, 2).nodes()] == largest
    assert [n.id for n in pr.top_k({"pagerank_score": "DESC"}, 2).nodes()] == largest
    assert [n.id for n in pr.top_k({"pagerank_score": "asc"}, 2).nodes()] == smallest
    assert [n.id for n in pr.sort_by({"pagerank_score": None}).nodes()][:2] == smallest

    for direction in ["descending", "sideways"]:
        with pytest.raises(Exception, match="must be 'asc' or 'desc'"):
            pr.top_k({"pagerank_score": direction}, 2)
        with pytest.raises(Exception, match="must be 'asc' or 'desc'"):
            pr.sort_by({"pagerank_score": direction})


def test_max_weight_matching():
    g = Graph()
    g.add_edge(0, 1, 2, {"weight": 5})
    g.add_edge(0, 2, 3, {"weight": 11})
    g.add_edge(0, 3, 4, {"weight": 5})

    # Run max weight matching with max cardinality set to false
    max_weight = algorithms.max_weight_matching(g, "weight", False)
    max_cardinality = algorithms.max_weight_matching(g, "weight")

    assert len(max_weight) == 1
    assert len(max_cardinality) == 2
    assert (2, 3) in max_weight
    assert (1, 2) in max_cardinality
    assert (3, 4) in max_cardinality

    assert max_weight.edges().id == [(2, 3)]
    assert sorted(max_cardinality.edges().id) == [(1, 2), (3, 4)]

    assert max_weight.src(3).id == 2
    assert max_weight.src(2) is None

    assert max_weight.dst(2).id == 3
    assert max_weight.dst(3) is None


def test_fast_rp():
    g = Graph()
    edges = [
        (1, 2, 1),
        (1, 3, 1),
        (2, 3, 1),
        (3, 1, 1),
        (2, 1, 1),
        (4, 5, 1),
        (4, 6, 1),
        (4, 7, 1),
        (5, 6, 1),
        (5, 7, 1),
        (6, 7, 1),
        (7, 5, 1),
        (6, 8, 1),
    ]
    for src, dst, ts in edges:
        g.add_edge(ts, src, dst)

    result = algorithms.fast_rp(g, 16, 1.0, [1.0, 1.0], 42)
    result = {n.id: v["embedding_state"] for n, v in result.items()}

    group_1 = [1, 2, 3]
    group_2 = [4, 5, 6, 7]
    for i in group_1:
        within_group = min(
            norm(np.array(result[i]) - np.array(result[j])) for j in group_1 if j != i
        )
        outside_group = min(
            norm(np.array(result[i]) - np.array(result[j])) for j in group_2
        )

        assert (
            within_group < outside_group
        )  # nearest neighbour in the embedding space should be in the same component


def test_local_clustering_coefficient_batch_without_v_matches_explicit_list():
    g = Graph()
    for name in ["a", "b", "c", "isolated"]:
        g.add_node(1, name)
    g.add_edge(1, "a", "b")
    g.add_edge(2, "b", "c")
    g.add_edge(3, "c", "a")

    explicit = algorithms.local_clustering_coefficient_batch(
        g, ["a", "b", "c", "isolated"]
    )
    for implicit in (
        algorithms.local_clustering_coefficient_batch(g),
        algorithms.local_clustering_coefficient_batch(g, []),
        algorithms.local_clustering_coefficient_batch(g, None),
    ):
        assert len(implicit) == 4
        # reading the result back used to panic on a fabricated node id
        assert sorted(implicit.nodes().name) == ["a", "b", "c", "isolated"]
        assert sorted((n.name, v["lcc"]) for n, v in implicit.items()) == sorted(
            (n.name, v["lcc"]) for n, v in explicit.items()
        )
        assert implicit.top_k({"lcc": "desc"}, 3) is not None
        assert implicit.sort_by({"lcc": "asc"}) is not None
    assert dict((n.name, v["lcc"]) for n, v in explicit.items()) == {
        "a": 1.0,
        "b": 1.0,
        "c": 1.0,
        "isolated": 0.0,
    }


def test_temporal_bipartite_graph_projection():
    g = Graph()
    for t, src, dst in [
        (1, "A", "1"),
        (3, "A", "2"),
        (3, "B", "2"),
        (4, "C", "3"),
        (6, "B", "3"),
    ]:
        g.add_node(t, src, node_type="Left")
        g.add_node(t, dst, node_type="Right")
        g.add_edge(t, src, dst)

    projected = algorithms.temporal_bipartite_graph_projection(g, 1, "Right")
    assert projected.has_edge("A", "B")
    assert not projected.has_edge("A", "C")

    # an invalid pivot type is an error
    with pytest.raises(Exception) as e:
        algorithms.temporal_bipartite_graph_projection(g, 1, "Item")
    assert "Node type 'Item' does not exist" in str(e.value)


def test_temporal_bipartite_graph_projection_refuses_negative_delta():
    g = Graph()
    g.add_node(1, "A", node_type="Left")
    g.add_node(1, "1", node_type="Right")
    g.add_edge(1, "A", "1")
    with pytest.raises(OverflowError):
        algorithms.temporal_bipartite_graph_projection(g, -1, "Right")


def test_temporal_bipartite_graph_projection_untyped_node_works():
    # one untyped node among typed ones is still an error
    g = Graph()
    g.add_node(1, "A", node_type="Left")
    g.add_node(1, "1", node_type="Right")
    g.add_edge(1, "A", "1")
    g.add_edge(2, "B", "1")
    projected = algorithms.temporal_bipartite_graph_projection(g, 5, "Right")
    assert projected.has_edge("A", "B")
    assert not projected.has_edge("A", "1")
    assert not projected.has_edge("B", "1")
    assert not projected.has_node("1")


def test_single_source_shortest_path_raises_on_a_missing_source():
    g = Graph()
    g.add_edge(0, "a", "b")

    with pytest.raises(Exception) as excinfo:
        algorithms.single_source_shortest_path(g, "nope")
    assert "Node nope does not exist" in str(excinfo.value)


def test_local_clustering_coefficient_batch_raises_on_a_missing_node():
    g = Graph()
    g.add_edge(0, "a", "b")

    with pytest.raises(Exception) as excinfo:
        algorithms.local_clustering_coefficient_batch(g, ["a", "nope"])
    assert "Node nope does not exist" in str(excinfo.value)


def test_sort_by_and_top_k_on_an_unknown_column_raise_a_regular_exception():
    g = Graph()
    g.add_edge(1, "a", "b")
    result = algorithms.degree_centrality(g)

    # a regular exception that names the valid columns, never a PanicException
    with pytest.raises(Exception, match="degree_centrality"):
        result.sort_by({"node": "asc"})
    with pytest.raises(Exception, match="degree_centrality"):
        result.top_k({"node": "asc"}, 1)


def test_groups_with_no_columns_raises_a_regular_exception():
    g = Graph()
    g.add_edge(1, "a", "b")

    # a regular exception, never a PanicException
    with pytest.raises(Exception, match="at least one column"):
        algorithms.hits(g).groups([])
