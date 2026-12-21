from raphtory import Graph, PersistentGraph
import pandas as pd
import pytest
import pyarrow as pa
import json
from pathlib import Path
import numpy as np
from datetime import datetime, timezone

base_dir = Path(__file__).parent

utc = timezone.utc


def build_graph():
    edges_df = pd.read_csv(base_dir / "data/network_traffic_edges.csv")
    edges_df["timestamp"] = pd.to_datetime(edges_df["timestamp"]).astype(
        "datetime64[ms, UTC]"
    )

    nodes_df = pd.read_csv(base_dir / "data/network_traffic_nodes.csv")
    nodes_df["timestamp"] = pd.to_datetime(nodes_df["timestamp"]).astype(
        "datetime64[ms, UTC]"
    )
    g = Graph()
    g.load_edges(
        edges_df,
        time="timestamp",
        src="source",
        dst="destination",
        properties=["data_size_MB"],
        layer_col="transaction_type",
        metadata=["is_encrypted"],
        shared_metadata={"datasource": "data/network_traffic_edges.csv"},
    )
    g.load_nodes(
        data=nodes_df,
        id="server_id",
        time="timestamp",
        properties=["OS_version", "primary_function", "uptime_days"],
        metadata=["server_name", "hardware_type"],
        shared_metadata={"datasource": "data/network_traffic_edges.csv"},
    )
    return g


def build_graph_without_datetime_type():
    edges_df = pd.read_csv(base_dir / "data/network_traffic_edges.csv")
    edges_df["timestamp"] = pd.to_datetime(edges_df["timestamp"])

    nodes_df = pd.read_csv(base_dir / "data/network_traffic_nodes.csv")
    nodes_df["timestamp"] = pd.to_datetime(nodes_df["timestamp"])

    g = Graph()
    g.load_edges(
        edges_df,
        time="timestamp",
        src="source",
        dst="destination",
        properties=["data_size_MB"],
        layer_col="transaction_type",
        metadata=["is_encrypted"],
        shared_metadata={"datasource": "data/network_traffic_edges.csv"},
    )
    g.load_nodes(
        data=nodes_df,
        id="server_id",
        time="timestamp",
        properties=["OS_version", "primary_function", "uptime_days"],
        metadata=["server_name", "hardware_type"],
        shared_metadata={"datasource": "data/network_traffic_edges.csv"},
    )
    return g


def test_graph_timestamp_list_properties():
    array_column = [np.array([1, 2, 3]), np.array([4, 5, 6]), np.array([7, 8, 9])]

    string_column = ["a", "b", "c"]
    bool_column = [True, False, True]
    int_column = [10, 20, 30]
    date_column = [datetime.now(), datetime.now(), datetime.now()]

    df = pd.DataFrame(
        {
            "array_column": array_column,
            "string_column": string_column,
            "bool_column": bool_column,
            "int_column": int_column,
            "date_column": date_column,
        }
    )

    df["date_column_ms"] = df["date_column"].astype("datetime64[ms]")
    df["date_column_us"] = df["date_column"].astype("datetime64[us]")
    df["date_column_ns"] = df["date_column"].astype("datetime64[ns]")

    g = Graph()
    g.load_nodes(
        df,
        time="date_column",
        id="string_column",
        properties=[
            "array_column",
            "date_column",
            "date_column_ms",
            "date_column_us",
            "date_column_ns",
        ],
    )

    assert g.node("a").properties.get("array_column").tolist() == [1, 2, 3]

    assert g.node("a").properties.get("date_column_ms") == df["date_column_ms"][0]
    assert g.node("a").properties.get("date_column_us") == df["date_column_us"][0]

    assert g.node("a").properties.get("date_column") == date_column[0]
    assert g.node("a").properties.get("date_column_ns") == df["date_column_ns"][0]


def test_graph_build_from_pandas_without_datetime_type():
    g = build_graph_without_datetime_type()
    assert g.node("ServerA").name == "ServerA"
    assert g.node("ServerA").earliest_time == 1693555200000


def test_py_vis():
    g = build_graph()
    pyvis_g = g.to_pyvis(directed=True)

    compare_list_of_dicts(
        pyvis_g.nodes,
        [
            {
                "color": "#97c2fc",
                "id": "ServerA",
                "label": "ServerA",
                "shape": "dot",
            },
            {
                "color": "#97c2fc",
                "id": "ServerB",
                "label": "ServerB",
                "shape": "dot",
            },
            {
                "color": "#97c2fc",
                "id": "ServerC",
                "label": "ServerC",
                "shape": "dot",
            },
            {
                "color": "#97c2fc",
                "id": "ServerD",
                "label": "ServerD",
                "shape": "dot",
            },
            {
                "color": "#97c2fc",
                "id": "ServerE",
                "label": "ServerE",
                "shape": "dot",
            },
        ],
    )

    compare_list_of_dicts(
        pyvis_g.edges,
        [
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerA",
                "title": "Critical System Request",
                "to": "ServerB",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerA",
                "title": "File Transfer",
                "to": "ServerC",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerB",
                "title": "Standard Service Request",
                "to": "ServerD",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerC",
                "title": "Critical System Request",
                "to": "ServerA",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerD",
                "title": "Administrative Command",
                "to": "ServerE",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerD",
                "title": "Standard Service Request",
                "to": "ServerC",
            },
            {
                "arrowStrikethrough": False,
                "arrows": "to",
                "color": "#000000",
                "from": "ServerE",
                "title": "File Transfer",
                "to": "ServerB",
            },
        ],
    )


def test_networkx_full_history():
    g = build_graph()

    networkxGraph = g.to_networkx()
    assert networkxGraph.number_of_nodes() == 5
    assert networkxGraph.number_of_edges() == 7

    nodeList = list(networkxGraph.nodes(data=True))
    server_list = [
        (
            "ServerA",
            {
                "metadata": {
                    "datasource": "data/network_traffic_edges.csv",
                    "hardware_type": "Blade Server",
                    "server_name": "Alpha",
                },
                "temporal": [
                    ("OS_version", ((1693555200000, 9), "Ubuntu 20.04")),
                    ("OS_version", ((1693555260000, 10), "Ubuntu 20.04")),
                    ("OS_version", ((1693555320000, 11), "Ubuntu 20.04")),
                    ("primary_function", ((1693555200000, 9), "Database")),
                    ("primary_function", ((1693555260000, 10), "Database")),
                    ("primary_function", ((1693555320000, 11), "Database")),
                    ("uptime_days", ((1693555200000, 9), 120)),
                    ("uptime_days", ((1693555260000, 10), 121)),
                    ("uptime_days", ((1693555320000, 11), 122)),
                ],
                "update_history": [
                    (1693555200000, 0),
                    (1693555200000, 9),
                    (1693555260000, 10),
                    (1693555320000, 11),
                    (1693555500000, 1),
                    (1693556400000, 4),
                ],
            },
        ),
        (
            "ServerB",
            {
                "metadata": {
                    "hardware_type": "Rack Server",
                    "datasource": "data/network_traffic_edges.csv",
                    "server_name": "Beta",
                },
                "temporal": [
                    ("OS_version", ((1693555500000, 12), "Red Hat 8.1")),
                    ("primary_function", ((1693555500000, 12), "Web Server")),
                    ("uptime_days", ((1693555500000, 12), 45)),
                ],
                "update_history": [
                    (1693555200000, 0),
                    (1693555500000, 12),
                    (1693555800000, 2),
                    (1693556700000, 5),
                ],
            },
        ),
        (
            "ServerC",
            {
                "metadata": {
                    "hardware_type": "Blade Server",
                    "datasource": "data/network_traffic_edges.csv",
                    "server_name": "Charlie",
                },
                "temporal": [
                    ("OS_version", ((1693555800000, 13), "Windows Server 2022")),
                    ("primary_function", ((1693555800000, 13), "File Storage")),
                    ("uptime_days", ((1693555800000, 13), 90)),
                ],
                "update_history": [
                    (1693555500000, 1),
                    (1693555800000, 13),
                    (1693556400000, 4),
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ],
            },
        ),
        (
            "ServerD",
            {
                "metadata": {
                    "hardware_type": "Tower Server",
                    "datasource": "data/network_traffic_edges.csv",
                    "server_name": "Delta",
                },
                "temporal": [
                    ("OS_version", ((1693556100000, 14), "Ubuntu 20.04")),
                    ("primary_function", ((1693556100000, 14), "Application Server")),
                    ("uptime_days", ((1693556100000, 14), 60)),
                ],
                "update_history": [
                    (1693555800000, 2),
                    (1693556100000, 3),
                    (1693556100000, 14),
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ],
            },
        ),
        (
            "ServerE",
            {
                "metadata": {
                    "server_name": "Echo",
                    "hardware_type": "Rack Server",
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [
                    ("OS_version", ((1693556400000, 15), "Red Hat 8.1")),
                    ("primary_function", ((1693556400000, 15), "Backup")),
                    ("uptime_days", ((1693556400000, 15), 30)),
                ],
                "update_history": [
                    (1693556100000, 3),
                    (1693556400000, 15),
                    (1693556700000, 5),
                ],
            },
        ),
    ]
    compare_list_of_dicts(nodeList, server_list)

    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693555200000, 0), 5.6)])],
                "layer": "Critical System Request",
                "update_history": [(1693555200000, 0)],
            },
        ),
        (
            "ServerA",
            "ServerC",
            {
                "metadata": {
                    "datasource": "data/network_traffic_edges.csv",
                    "is_encrypted": False,
                },
                "temporal": [("data_size_MB", [((1693555500000, 1), 7.1)])],
                "layer": "File Transfer",
                "update_history": [(1693555500000, 1)],
            },
        ),
        (
            "ServerB",
            "ServerD",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693555800000, 2), 3.2)])],
                "layer": "Standard Service Request",
                "update_history": [(1693555800000, 2)],
            },
        ),
        (
            "ServerC",
            "ServerA",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693556400000, 4), 4.5)])],
                "layer": "Critical System Request",
                "update_history": [(1693556400000, 4)],
            },
        ),
        (
            "ServerD",
            "ServerE",
            {
                "metadata": {
                    "is_encrypted": False,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693556100000, 3), 8.9)])],
                "layer": "Administrative Command",
                "update_history": [(1693556100000, 3)],
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [
                    (
                        "data_size_MB",
                        [
                            ((1693557000000, 6), 5.0),
                            ((1693557060000, 7), 10.0),
                            ((1693557120000, 8), 15.0),
                        ],
                    )
                ],
                "layer": "Standard Service Request",
                "update_history": [
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ],
            },
        ),
        (
            "ServerE",
            "ServerB",
            {
                "metadata": {
                    "is_encrypted": False,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693556700000, 5), 6.2)])],
                "layer": "File Transfer",
                "update_history": [(1693556700000, 5)],
            },
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)


def test_networkx_exploded():
    g = build_graph()

    networkxGraph = g.to_networkx(explode_edges=True)
    assert networkxGraph.number_of_nodes() == 5
    assert networkxGraph.number_of_edges() == 9

    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {
                "metadata": {
                    "datasource": "data/network_traffic_edges.csv",
                    "is_encrypted": True,
                },
                "temporal": [("data_size_MB", [((1693555200000, 0), 5.6)])],
                "layer": "Critical System Request",
                "update_history": (1693555200000, 0),
            },
        ),
        (
            "ServerA",
            "ServerC",
            {
                "metadata": {
                    "is_encrypted": False,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693555500000, 1), 7.1)])],
                "layer": "File Transfer",
                "update_history": (1693555500000, 1),
            },
        ),
        (
            "ServerB",
            "ServerD",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693555800000, 2), 3.2)])],
                "layer": "Standard Service Request",
                "update_history": (1693555800000, 2),
            },
        ),
        (
            "ServerC",
            "ServerA",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693556400000, 4), 4.5)])],
                "layer": "Critical System Request",
                "update_history": (1693556400000, 4),
            },
        ),
        (
            "ServerD",
            "ServerE",
            {
                "metadata": {
                    "datasource": "data/network_traffic_edges.csv",
                    "is_encrypted": False,
                },
                "temporal": [("data_size_MB", [((1693556100000, 3), 8.9)])],
                "layer": "Administrative Command",
                "update_history": (1693556100000, 3),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693557000000, 6), 5.0)])],
                "layer": "Standard Service Request",
                "update_history": (1693557000000, 6),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "metadata": {
                    "datasource": "data/network_traffic_edges.csv",
                    "is_encrypted": True,
                },
                "temporal": [("data_size_MB", [((1693557060000, 7), 10.0)])],
                "layer": "Standard Service Request",
                "update_history": (1693557060000, 7),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "metadata": {
                    "is_encrypted": True,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693557120000, 8), 15.0)])],
                "layer": "Standard Service Request",
                "update_history": (1693557120000, 8),
            },
        ),
        (
            "ServerE",
            "ServerB",
            {
                "metadata": {
                    "is_encrypted": False,
                    "datasource": "data/network_traffic_edges.csv",
                },
                "temporal": [("data_size_MB", [((1693556700000, 5), 6.2)])],
                "layer": "File Transfer",
                "update_history": (1693556700000, 5),
            },
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)


def test_networkx_no_props():
    g = build_graph()

    networkxGraph = g.to_networkx(
        include_node_properties=False, include_edge_properties=False
    )

    nodeList = list(networkxGraph.nodes(data=True))
    resultList = [
        (
            "ServerA",
            {
                "update_history": [
                    (1693555200000, 0),
                    (1693555200000, 9),
                    (1693555260000, 10),
                    (1693555320000, 11),
                    (1693555500000, 1),
                    (1693556400000, 4),
                ]
            },
        ),
        (
            "ServerB",
            {
                "update_history": [
                    (1693555200000, 0),
                    (1693555500000, 12),
                    (1693555800000, 2),
                    (1693556700000, 5),
                ]
            },
        ),
        (
            "ServerC",
            {
                "update_history": [
                    (1693555500000, 1),
                    (1693555800000, 13),
                    (1693556400000, 4),
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ]
            },
        ),
        (
            "ServerD",
            {
                "update_history": [
                    (1693555800000, 2),
                    (1693556100000, 3),
                    (1693556100000, 14),
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ]
            },
        ),
        (
            "ServerE",
            {
                "update_history": [
                    (1693556100000, 3),
                    (1693556400000, 15),
                    (1693556700000, 5),
                ]
            },
        ),
    ]
    compare_list_of_dicts(nodeList, resultList)

    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {
                "layer": "Critical System Request",
                "update_history": [(1693555200000, 0)],
            },
        ),
        (
            "ServerA",
            "ServerC",
            {"layer": "File Transfer", "update_history": [(1693555500000, 1)]},
        ),
        (
            "ServerB",
            "ServerD",
            {
                "layer": "Standard Service Request",
                "update_history": [(1693555800000, 2)],
            },
        ),
        (
            "ServerC",
            "ServerA",
            {
                "layer": "Critical System Request",
                "update_history": [(1693556400000, 4)],
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "layer": "Standard Service Request",
                "update_history": [
                    (1693557000000, 6),
                    (1693557060000, 7),
                    (1693557120000, 8),
                ],
            },
        ),
        (
            "ServerD",
            "ServerE",
            {"layer": "Administrative Command", "update_history": [(1693556100000, 3)]},
        ),
        (
            "ServerE",
            "ServerB",
            {"layer": "File Transfer", "update_history": [(1693556700000, 5)]},
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)

    networkxGraph = g.to_networkx(
        include_node_properties=False,
        include_edge_properties=False,
        include_update_history=False,
    )

    nodeList = list(networkxGraph.nodes(data=True))
    resultList = [
        ("ServerA", {}),
        ("ServerB", {}),
        ("ServerC", {}),
        ("ServerD", {}),
        ("ServerE", {}),
    ]
    compare_list_of_dicts(nodeList, resultList)

    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        ("ServerA", "ServerB", {"layer": "Critical System Request"}),
        ("ServerA", "ServerC", {"layer": "File Transfer"}),
        ("ServerB", "ServerD", {"layer": "Standard Service Request"}),
        ("ServerC", "ServerA", {"layer": "Critical System Request"}),
        ("ServerD", "ServerC", {"layer": "Standard Service Request"}),
        ("ServerD", "ServerE", {"layer": "Administrative Command"}),
        ("ServerE", "ServerB", {"layer": "File Transfer"}),
    ]
    compare_list_of_dicts(edgeList, resultList)

    networkxGraph = g.to_networkx(include_edge_properties=False, explode_edges=True)
    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {"layer": "Critical System Request", "update_history": (1693555200000, 0)},
        ),
        (
            "ServerA",
            "ServerC",
            {"layer": "File Transfer", "update_history": (1693555500000, 1)},
        ),
        (
            "ServerB",
            "ServerD",
            {"layer": "Standard Service Request", "update_history": (1693555800000, 2)},
        ),
        (
            "ServerC",
            "ServerA",
            {"layer": "Critical System Request", "update_history": (1693556400000, 4)},
        ),
        (
            "ServerD",
            "ServerC",
            {"layer": "Standard Service Request", "update_history": (1693557000000, 6)},
        ),
        (
            "ServerD",
            "ServerC",
            {"layer": "Standard Service Request", "update_history": (1693557060000, 7)},
        ),
        (
            "ServerD",
            "ServerC",
            {"layer": "Standard Service Request", "update_history": (1693557120000, 8)},
        ),
        (
            "ServerD",
            "ServerE",
            {"layer": "Administrative Command", "update_history": (1693556100000, 3)},
        ),
        (
            "ServerE",
            "ServerB",
            {"layer": "File Transfer", "update_history": (1693556700000, 5)},
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)


def test_networkx_no_history():
    g = build_graph()

    networkxGraph = g.to_networkx(
        include_property_history=False, include_update_history=False
    )

    nodeList = list(networkxGraph.nodes(data=True))
    resultList = [
        (
            "ServerA",
            {
                "OS_version": "Ubuntu 20.04",
                "datasource": "data/network_traffic_edges.csv",
                "hardware_type": "Blade Server",
                "primary_function": "Database",
                "server_name": "Alpha",
                "uptime_days": 122,
            },
        ),
        (
            "ServerB",
            {
                "OS_version": "Red Hat 8.1",
                "datasource": "data/network_traffic_edges.csv",
                "hardware_type": "Rack Server",
                "primary_function": "Web Server",
                "server_name": "Beta",
                "uptime_days": 45,
            },
        ),
        (
            "ServerC",
            {
                "OS_version": "Windows Server 2022",
                "datasource": "data/network_traffic_edges.csv",
                "hardware_type": "Blade Server",
                "primary_function": "File Storage",
                "server_name": "Charlie",
                "uptime_days": 90,
            },
        ),
        (
            "ServerD",
            {
                "OS_version": "Ubuntu 20.04",
                "datasource": "data/network_traffic_edges.csv",
                "hardware_type": "Tower Server",
                "primary_function": "Application Server",
                "server_name": "Delta",
                "uptime_days": 60,
            },
        ),
        (
            "ServerE",
            {
                "OS_version": "Red Hat 8.1",
                "datasource": "data/network_traffic_edges.csv",
                "hardware_type": "Rack Server",
                "primary_function": "Backup",
                "server_name": "Echo",
                "uptime_days": 30,
            },
        ),
    ]
    compare_list_of_dicts(nodeList, resultList)

    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {
                "data_size_MB": 5.6,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Critical System Request",
            },
        ),
        (
            "ServerA",
            "ServerC",
            {
                "data_size_MB": 7.1,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "File Transfer",
            },
        ),
        (
            "ServerB",
            "ServerD",
            {
                "data_size_MB": 3.2,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
            },
        ),
        (
            "ServerC",
            "ServerA",
            {
                "data_size_MB": 4.5,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Critical System Request",
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "data_size_MB": 15.0,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
            },
        ),
        (
            "ServerD",
            "ServerE",
            {
                "data_size_MB": 8.9,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "Administrative Command",
            },
        ),
        (
            "ServerE",
            "ServerB",
            {
                "data_size_MB": 6.2,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "File Transfer",
            },
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)

    networkxGraph = g.to_networkx(include_property_history=False, explode_edges=True)
    edgeList = list(networkxGraph.edges(data=True))
    resultList = [
        (
            "ServerA",
            "ServerB",
            {
                "data_size_MB": 5.6,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Critical System Request",
                "update_history": (1693555200000, 0),
            },
        ),
        (
            "ServerA",
            "ServerC",
            {
                "data_size_MB": 7.1,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "File Transfer",
                "update_history": (1693555500000, 1),
            },
        ),
        (
            "ServerB",
            "ServerD",
            {
                "data_size_MB": 3.2,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
                "update_history": (1693555800000, 2),
            },
        ),
        (
            "ServerC",
            "ServerA",
            {
                "data_size_MB": 4.5,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Critical System Request",
                "update_history": (1693556400000, 4),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "data_size_MB": 5.0,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
                "update_history": (1693557000000, 6),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "data_size_MB": 10.0,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
                "update_history": (1693557060000, 7),
            },
        ),
        (
            "ServerD",
            "ServerC",
            {
                "data_size_MB": 15.0,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": True,
                "layer": "Standard Service Request",
                "update_history": (1693557120000, 8),
            },
        ),
        (
            "ServerD",
            "ServerE",
            {
                "data_size_MB": 8.9,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "Administrative Command",
                "update_history": (1693556100000, 3),
            },
        ),
        (
            "ServerE",
            "ServerB",
            {
                "data_size_MB": 6.2,
                "datasource": "data/network_traffic_edges.csv",
                "is_encrypted": False,
                "layer": "File Transfer",
                "update_history": (1693556700000, 5),
            },
        ),
    ]
    compare_list_of_dicts(edgeList, resultList)


def normalise_dict(d):
    s = json.dumps(
        d,
        ensure_ascii=True,
        sort_keys=True,
        default=lambda o: o.tolist() if isinstance(o, np.ndarray) else o,
    )
    return s


def compare_list_of_dicts(list1, list2):
    assert sorted(normalise_dict(v) for v in list1) == sorted(
        normalise_dict(v) for v in list2
    )


def build_node_update_graph():
    g = Graph()
    g.add_node(1, "a", properties={"x": 1}, node_type="server")
    g.add_node(2, "a", properties={"y": "up"})
    g.add_node(3, "b")
    g.add_node(4, "b", properties={"x": 7}, layer="maintenance")
    g.node("a").add_metadata({"rack": 3})
    g.node("b").add_metadata({"owner": "ops"})
    return g


def cells(df):
    """The rows of a DataFrame as tuples, with empty cells as None."""
    return [
        tuple(None if pd.isna(v) else v for v in row)
        for row in df.itertuples(index=False)
    ]


def node_rows(df):
    """The rows of a node update DataFrame without event ids, sorted by node and time."""
    return sorted(cells(df.drop(columns="_event_id")), key=lambda row: (row[0], row[2]))


NODE_UPDATE_COLS = ["_node_id", "_timestamp", "_event_id", "_layer"]


def test_nodes_to_df_history():
    df, _ = build_node_update_graph().nodes.to_df()

    assert list(df.columns) == [
        "_node_id",
        "_node_type",
        "_timestamp",
        "_event_id",
        "_layer",
        "x",
        "y",
    ]
    assert node_rows(df) == [
        ("a", "server", 1, None, 1, None),
        ("a", "server", 2, None, None, "up"),
        ("b", None, 3, None, None, None),
        ("b", None, 4, "maintenance", 7, None),
    ]
    event_ids = df["_event_id"]
    assert event_ids.notna().all() and event_ids.is_unique
    # an integer property keeps its type even though some updates leave it empty
    assert str(df["x"].dtype) == "int64[pyarrow]"


def test_nodes_to_df_latest():
    g = build_node_update_graph()
    g.add_node(5, "a", properties={"x": 2})  # replaces a's x from time 1
    g.add_edge(6, "a", "c")  # c only exists through an edge
    df, _ = g.nodes.to_df(latest_only=True)
    history, _ = g.nodes.to_df()

    assert list(df.columns) == list(history.columns)
    # only the updates that hold a property's latest value, each with just those properties
    assert node_rows(df) == [
        ("a", "server", 2, None, None, "up"),
        ("a", "server", 5, None, 2, None),
        ("b", None, 4, "maintenance", 7, None),
    ]
    # each row is an update from the history, with the same time, event id and layer
    assert set(cells(df[NODE_UPDATE_COLS])) <= set(cells(history[NODE_UPDATE_COLS]))
    # rows are grouped by node, in node order
    with_rows = set(df["_node_id"])
    assert list(dict.fromkeys(df["_node_id"])) == [
        node for node in g.nodes.id if node in with_rows
    ]
    # the values are the latest values the properties API reports
    for name in ["x", "y"]:
        values = {
            node: value
            for node, value in zip(df["_node_id"], df[name])
            if not pd.isna(value)
        }
        latest = g.nodes.properties.temporal.get(name).value()
        assert values == {
            node: value for node, value in zip(g.nodes.id, latest) if value is not None
        }
    # an integer property keeps its type even though some rows leave it empty
    assert str(df["x"].dtype) == "int64[pyarrow]"


def test_nodes_to_df_latest_follows_the_view():
    g = build_node_update_graph()

    # b's update at time 4 is outside the window, and its update at time 3 sets no property
    df, _ = g.window(0, 4).nodes.to_df(latest_only=True)
    assert node_rows(df) == [
        ("a", "server", 1, None, 1, None),
        ("a", "server", 2, None, None, "up"),
    ]

    # b's update on the "other" layer is outside the view
    g.add_node(5, "b", properties={"x": 9}, layer="other")
    view = g.layer("maintenance")
    df, _ = view.nodes.to_df(latest_only=True)
    assert node_rows(df) == [
        ("a", "server", 1, None, 1, None),
        ("a", "server", 2, None, None, "up"),
        ("b", None, 4, "maintenance", 7, None),
    ]
    values = {
        node: value
        for node, value in zip(df["_node_id"], df["x"])
        if not pd.isna(value)
    }
    assert values == dict(
        zip(view.nodes.id, view.nodes.properties.temporal.get("x").value())
    )


def test_nodes_to_df_latest_persistent_window():
    g = PersistentGraph()
    g.add_node(1, "a", properties={"x": 1})
    g.add_node(2, "a", properties={"y": "up"})
    g.add_node(6, "a", properties={"x": 3})
    view = g.window(4, 10)
    df, _ = view.nodes.to_df(latest_only=True)

    # y was set before the window, so it is seen at the start of the window
    assert node_rows(df) == [
        ("a", None, 4, None, None, "up"),
        ("a", None, 6, None, 3, None),
    ]
    history, _ = view.nodes.to_df()
    assert set(cells(df[NODE_UPDATE_COLS])) <= set(cells(history[NODE_UPDATE_COLS]))


def test_nodes_to_df_metadata():
    g = build_node_update_graph()
    g.add_edge(6, "a", "c")  # c only exists through an edge
    _, metadata = g.nodes.to_df()

    assert list(metadata.columns) == ["_node_id", "_node_type", "rack", "owner"]
    # one row per node, in node order, whether or not the node has metadata
    assert list(metadata["_node_id"]) == list(g.nodes.id)
    assert sorted(cells(metadata)) == [
        ("a", "server", 3, None),
        ("b", None, None, "ops"),
        ("c", None, None, None),
    ]
    # an integer key keeps its type even though some nodes have no value for it
    assert str(metadata["rack"].dtype) == "int64[pyarrow]"
    # the metadata does not depend on how the updates are returned
    for kwargs in [{"latest_only": True}, {"convert_datetime": True}]:
        assert g.nodes.to_df(**kwargs)[1].equals(metadata)


def test_nodes_to_df_follows_the_view():
    g = build_node_update_graph()

    updates, _ = g.window(2, 4).nodes.to_df()
    assert sorted(zip(updates["_node_id"], updates["_timestamp"])) == [
        ("a", 2),
        ("b", 3),
    ]
    _, metadata = g.window(0, 3).nodes.to_df()
    assert cells(metadata) == [("a", "server", 3, None)]

    updates, metadata = g.nodes.type_filter(["server"]).to_df()
    assert set(updates["_node_id"]) == {"a"}
    assert cells(metadata) == [("a", "server", 3, None)]


def load_node_tables(updates, metadata):
    """A graph built from the node tables returned by `to_df` or `to_arrow`."""
    g = Graph()
    g.load_nodes(
        updates,
        time="_timestamp",
        id="_node_id",
        event_id="_event_id",
        layer_col="_layer",
        node_type_col="_node_type",
        properties=["x", "y"],
    )
    g.load_node_metadata(
        metadata,
        id="_node_id",
        node_type_col="_node_type",
        metadata=["rack", "owner"],
    )
    return g


def test_nodes_to_df_round_trip():
    updates, metadata = build_node_update_graph().nodes.to_df()

    loaded = load_node_tables(updates, metadata).nodes
    loaded_updates, loaded_metadata = loaded.to_df()
    assert node_rows(loaded_updates) == node_rows(updates)
    assert sorted(cells(loaded_metadata)) == sorted(cells(metadata))


def test_nodes_to_arrow():
    nodes = build_node_update_graph().nodes

    # the tables of to_df, before the conversion to pandas
    for kwargs in [{}, {"latest_only": True}, {"convert_datetime": True}]:
        tables = nodes.to_arrow(**kwargs)
        dfs = nodes.to_df(**kwargs)
        assert len(tables) == len(dfs) == 2
        for table, df in zip(tables, dfs):
            assert isinstance(table, pa.Table)
            assert table.to_pandas(types_mapper=pd.ArrowDtype).equals(df)

    updates, metadata = nodes.to_arrow()
    assert updates.schema.field("_timestamp").type == pa.int64()
    assert updates.schema.field("x").type == pa.int64()
    assert metadata.schema.field("rack").type == pa.int64()


def test_nodes_arrow_streams():
    g = build_node_update_graph()
    properties, metadata = g.nodes.properties, g.nodes.metadata

    # the streams are the tables of to_arrow: the latest values, every update and the metadata
    assert pa.table(properties).equals(g.nodes.to_arrow(latest_only=True)[0])
    assert pa.table(properties.temporal).equals(g.nodes.to_arrow()[0])
    assert pa.table(metadata).equals(g.nodes.to_arrow()[1])
    # the views work as before
    assert properties.keys() == ["x", "y"]
    assert properties.temporal.get("x").value() == [1, 7]
    assert metadata.keys() == ["rack", "owner"]
    assert metadata.as_dict() == {"rack": [3, None], "owner": [None, "ops"]}


def test_nodes_arrow_streams_follow_the_view():
    g = build_node_update_graph()
    pg = PersistentGraph()
    pg.add_node(1, "a", properties={"x": 1})
    pg.add_node(6, "a", properties={"x": 3})

    for nodes in [
        g.window(0, 3).nodes,
        g.nodes.type_filter(["server"]),
        g.layer("maintenance").nodes,
        pg.window(4, 10).nodes,
    ]:
        updates, metadata = nodes.to_arrow(latest_only=True)
        assert pa.table(nodes.properties).equals(updates)
        assert pa.table(nodes.properties.temporal).equals(nodes.to_arrow()[0])
        assert pa.table(nodes.metadata).equals(metadata)


def test_path_arrow_streams():
    g = build_node_update_graph()
    g.add_node(5, "c", properties={"x": 5})
    g.add_edge(5, "a", "b")
    g.add_edge(5, "a", "c")
    g.add_edge(5, "b", "c")
    g.node("c").add_metadata({"rack": 9})
    path = g.node("a").neighbours.neighbours
    path_nodes = path.id.collect()
    assert sorted(path_nodes) == ["a", "a", "b", "c"]

    # the rows of each node on the path, in path order, so a node reached twice has its rows twice
    for view, table in [
        (path.properties, g.nodes.to_arrow(latest_only=True)[0]),
        (path.properties.temporal, g.nodes.to_arrow()[0]),
        (path.metadata, g.nodes.to_arrow()[1]),
    ]:
        expected = [
            row
            for node in path_nodes
            for row in table.to_pylist()
            if row["_node_id"] == node
        ]
        assert pa.table(view).to_pylist() == expected


def test_arrow_stream_requested_schema():
    g = build_node_update_graph()

    # the columns are cast to a requested schema they can be cast to
    metadata = g.nodes.metadata
    schema = pa.table(metadata).schema
    schema = schema.set(schema.get_field_index("rack"), pa.field("rack", pa.float64()))
    table = pa.RecordBatchReader.from_stream(metadata, schema=schema).read_all()
    assert table.schema.field("rack").type == pa.float64()
    assert table.column("rack").to_pylist() == [3.0, None]

    # so the time column can be requested as datetimes
    temporal = g.nodes.properties.temporal
    schema = pa.table(temporal).schema
    time = pa.field("_timestamp", pa.timestamp("ms", tz="UTC"))
    schema = schema.set(schema.get_field_index("_timestamp"), time)
    table = pa.RecordBatchReader.from_stream(temporal, schema=schema).read_all()
    assert table.schema.field("_timestamp").type == pa.timestamp("ms", tz="UTC")


def test_property_views_repr():
    g = Graph()
    for node in range(12):
        g.add_node(node, node, properties={"x": node})
        g.node(node).add_metadata({"m": node})
    nodes = g.nodes

    for view, start in [
        (nodes.properties, "Properties({x: PyPropValueList(["),
        (nodes.properties.temporal, "TemporalProperties({x: PyTemporalPropList(["),
        (nodes.metadata, "Metadata({m: PyPropValueList(["),
    ]:
        text = repr(view)
        assert text.startswith(start)
        # only the values of the first 10 nodes are shown
        assert text.endswith(", ...])})")


def build_edge_update_graph():
    g = Graph()
    g.add_edge(1, "a", "b", properties={"w": 1})
    g.add_edge(2, "a", "b", properties={"label": "up"})
    g.add_edge(3, "b", "c")
    g.add_edge(4, "b", "c", properties={"w": 7}, layer="maintenance")
    g.edge("a", "b").add_metadata({"capacity": 3})
    g.edge("b", "c").add_metadata({"owner": "ops"}, layer="maintenance")
    return g


def edge_rows(df):
    """The rows of an edge update DataFrame without event ids, sorted by edge and time."""
    return sorted(
        cells(df.drop(columns="_event_id")),
        key=lambda row: (row[1], row[2], row[0]),
    )


EDGE_UPDATE = [
    "_timestamp",
    "_event_id",
    "_src_node_id",
    "_dst_node_id",
    "_layer",
]


def test_edges_to_df_history():
    df, _ = build_edge_update_graph().edges.to_df()

    assert list(df.columns) == [
        "_timestamp",
        "_event_id",
        "_src_node_id",
        "_dst_node_id",
        "_layer",
        "w",
        "label",
    ]
    assert edge_rows(df) == [
        (1, "a", "b", "_default", 1, None),
        (2, "a", "b", "_default", None, "up"),
        (3, "b", "c", "_default", None, None),
        (4, "b", "c", "maintenance", 7, None),
    ]
    event_ids = df["_event_id"]
    assert event_ids.notna().all() and event_ids.is_unique
    # an integer property keeps its type even though some updates leave it empty
    assert str(df["w"].dtype) == "int64[pyarrow]"


def test_edges_to_df_latest():
    g = build_edge_update_graph()
    g.add_edge(5, "a", "b", properties={"w": 2})  # replaces a->b's w from time 1
    df, _ = g.edges.to_df(latest_only=True)
    history, _ = g.edges.to_df()

    assert list(df.columns) == list(history.columns)
    # only the updates that hold a property's latest value, each with just those properties
    assert edge_rows(df) == [
        (2, "a", "b", "_default", None, "up"),
        (5, "a", "b", "_default", 2, None),
        (4, "b", "c", "maintenance", 7, None),
    ]
    # each row is an update from the history, with the same time, event id and layer
    assert set(cells(df[EDGE_UPDATE])) <= set(cells(history[EDGE_UPDATE]))
    # rows are grouped by edge, in edge order
    edges = list(zip(df["_src_node_id"], df["_dst_node_id"]))
    assert list(dict.fromkeys(edges)) == [edge for edge in g.edges.id if edge in edges]
    # the values are the latest values the properties API reports
    for name in ["w", "label"]:
        values = {
            edge: value for edge, value in zip(edges, df[name]) if not pd.isna(value)
        }
        latest = g.edges.properties.temporal.get(name).value()
        assert values == {
            edge: value for edge, value in zip(g.edges.id, latest) if value is not None
        }
    # an integer property keeps its type even though some rows leave it empty
    assert str(df["w"].dtype) == "int64[pyarrow]"


def test_edges_to_df_latest_follows_the_view():
    g = build_edge_update_graph()

    # b->c's update at time 4 is outside the window, and its update at time 3 sets no property
    df, _ = g.window(0, 4).edges.to_df(latest_only=True)
    assert edge_rows(df) == [
        (1, "a", "b", "_default", 1, None),
        (2, "a", "b", "_default", None, "up"),
    ]

    # b->c's update on the "other" layer is outside the view
    g.add_edge(5, "b", "c", properties={"w": 9}, layer="other")
    view = g.layers(["_default", "maintenance"])
    df, _ = view.edges.to_df(latest_only=True)
    assert edge_rows(df) == [
        (1, "a", "b", "_default", 1, None),
        (2, "a", "b", "_default", None, "up"),
        (4, "b", "c", "maintenance", 7, None),
    ]
    edges = zip(df["_src_node_id"], df["_dst_node_id"])
    values = {edge: value for edge, value in zip(edges, df["w"]) if not pd.isna(value)}
    assert values == dict(
        zip(view.edges.id, view.edges.properties.temporal.get("w").value())
    )

    # with the layers exploded, each layer of an edge has its own latest values
    df, _ = g.edges.explode_layers().to_df(latest_only=True)
    assert edge_rows(df) == [
        (1, "a", "b", "_default", 1, None),
        (2, "a", "b", "_default", None, "up"),
        (4, "b", "c", "maintenance", 7, None),
        (5, "b", "c", "other", 9, None),
    ]


def test_edges_to_df_latest_persistent_window():
    g = PersistentGraph()
    g.add_edge(1, "a", "b", properties={"w": 1}, layer="x")
    g.add_edge(2, "a", "b", properties={"w": 2}, layer="y")
    g.add_edge(3, "a", "b", properties={"label": "up"})
    g.add_edge(6, "a", "b", properties={"label": "down"})
    view = g.window(4, 10)
    df, _ = view.edges.to_df(latest_only=True)

    # w was last set on layer "y" before the window, so it is seen at the start of the window
    assert edge_rows(df) == [
        (4, "a", "b", "y", 2, None),
        (6, "a", "b", "_default", None, "down"),
    ]
    assert view.edges.properties.temporal.get("w").value() == [2]
    history, _ = view.edges.to_df()
    assert set(cells(df[EDGE_UPDATE])) <= set(cells(history[EDGE_UPDATE]))


def test_edges_to_df_metadata():
    g = build_edge_update_graph()
    _, metadata = g.edges.to_df()

    assert list(metadata.columns) == [
        "_src_node_id",
        "_dst_node_id",
        "_layer",
        "capacity",
        "owner",
    ]
    # one row per layer of each edge, in edge order, whether or not the edge has metadata there
    assert cells(metadata) == [
        ("a", "b", "_default", 3, None),
        ("b", "c", "_default", None, None),
        ("b", "c", "maintenance", None, "ops"),
    ]
    # the values are the metadata the properties API reports for each layer of each edge
    layers = g.edges.explode_layers()
    for name in ["capacity", "owner"]:
        values = [None if pd.isna(value) else value for value in metadata[name]]
        assert values == list(layers.metadata.get(name))
    # an integer key keeps its type even though some edges have no value for it
    assert str(metadata["capacity"].dtype) == "int64[pyarrow]"
    # the metadata does not depend on how the updates are returned
    for kwargs in [{"latest_only": True}, {"convert_datetime": True}]:
        assert g.edges.to_df(**kwargs)[1].equals(metadata)


def test_edges_to_df_follows_the_view():
    g = build_edge_update_graph()

    updates, _ = g.window(2, 4).edges.to_df()
    rows = zip(updates["_src_node_id"], updates["_dst_node_id"], updates["_timestamp"])
    assert sorted(rows) == [("a", "b", 2), ("b", "c", 3)]
    # b->c has no update on the "maintenance" layer in the window
    _, metadata = g.window(0, 4).edges.to_df()
    assert cells(metadata) == [
        ("a", "b", "_default", 3, None),
        ("b", "c", "_default", None, None),
    ]

    _, metadata = g.layer("maintenance").edges.to_df()
    assert cells(metadata) == [("b", "c", "maintenance", None, "ops")]

    updates, metadata = g.node("a").out_edges.to_df()
    assert set(zip(updates["_src_node_id"], updates["_dst_node_id"])) == {("a", "b")}
    assert cells(metadata) == [("a", "b", "_default", 3, None)]


def test_edges_to_df_exploded_edges():
    edges = build_edge_update_graph().edges
    history, metadata = edges.to_df()

    # an exploded edge is a single update, so it has the same rows as the edges it came from
    exploded, exploded_metadata = edges.explode().to_df()
    assert edge_rows(exploded) == edge_rows(history)
    layers, layers_metadata = edges.explode_layers().to_df()
    assert edge_rows(layers) == edge_rows(history)

    # an edge restricted to a layer has the metadata row of that layer
    assert layers_metadata.equals(metadata)
    # an exploded edge has the metadata row of its layer, so that row repeats once per update
    assert cells(exploded_metadata) == [
        ("a", "b", "_default", 3, None),
        ("a", "b", "_default", 3, None),
        ("b", "c", "_default", None, None),
        ("b", "c", "maintenance", None, "ops"),
    ]


def load_edge_tables(updates, metadata):
    """A graph built from the edge tables returned by `to_df` or `to_arrow`."""
    g = Graph()
    g.load_edges(
        updates,
        time="_timestamp",
        src="_src_node_id",
        dst="_dst_node_id",
        event_id="_event_id",
        layer_col="_layer",
        properties=["w", "label"],
    )
    g.load_edge_metadata(
        metadata,
        src="_src_node_id",
        dst="_dst_node_id",
        layer_col="_layer",
        metadata=["capacity", "owner"],
    )
    return g


def test_edges_to_df_round_trip():
    updates, metadata = build_edge_update_graph().edges.to_df()

    loaded = load_edge_tables(updates, metadata).edges
    loaded_updates, loaded_metadata = loaded.to_df()
    assert edge_rows(loaded_updates) == edge_rows(updates)
    assert sorted(cells(loaded_metadata)) == sorted(cells(metadata))


def test_edges_to_arrow():
    edges = build_edge_update_graph().edges

    # the tables of to_df, before the conversion to pandas
    for kwargs in [{}, {"latest_only": True}, {"convert_datetime": True}]:
        tables = edges.to_arrow(**kwargs)
        dfs = edges.to_df(**kwargs)
        assert len(tables) == len(dfs) == 2
        for table, df in zip(tables, dfs):
            assert isinstance(table, pa.Table)
            assert table.to_pandas(types_mapper=pd.ArrowDtype).equals(df)

    updates, metadata = edges.to_arrow()
    assert updates.schema.field("_timestamp").type == pa.int64()
    assert updates.schema.field("w").type == pa.int64()
    assert metadata.schema.field("capacity").type == pa.int64()


def test_edges_arrow_streams():
    edges = build_edge_update_graph().edges

    # the streams are the tables of to_arrow, whichever edges the collection holds
    for collection in [edges, edges.explode(), edges.explode_layers()]:
        updates, metadata = collection.to_arrow(latest_only=True)
        assert pa.table(collection.properties).equals(updates)
        assert pa.table(collection.properties.temporal).equals(collection.to_arrow()[0])
        assert pa.table(collection.metadata).equals(metadata)
    # the views work as before
    assert edges.properties.keys() == ["w", "label"]
    assert edges.properties.temporal.get("w").value() == [1, 7]


def test_edges_arrow_streams_follow_the_view():
    g = build_edge_update_graph()
    pg = PersistentGraph()
    pg.add_edge(1, "a", "b", properties={"w": 1}, layer="x")
    pg.add_edge(2, "a", "b", properties={"w": 2}, layer="y")
    pg.add_edge(6, "a", "b", properties={"label": "down"})
    pg.edge("a", "b").add_metadata({"capacity": 3}, layer="x")

    for edges in [
        g.window(0, 3).edges,
        g.layer("maintenance").edges,
        g.node("b").out_edges,
        pg.window(4, 10).edges,
    ]:
        updates, metadata = edges.to_arrow(latest_only=True)
        assert pa.table(edges.properties).equals(updates)
        assert pa.table(edges.properties.temporal).equals(edges.to_arrow()[0])
        assert pa.table(edges.metadata).equals(metadata)


def test_to_df_convert_datetime():
    for collection in [
        build_node_update_graph().nodes,
        build_edge_update_graph().edges,
    ]:
        df, _ = collection.to_df(convert_datetime=True)

        assert str(df["_timestamp"].dtype) == "timestamp[ms, tz=UTC][pyarrow]"
        assert sorted(df["_timestamp"]) == [
            datetime(1970, 1, 1, microsecond=t * 1000, tzinfo=utc) for t in [1, 2, 3, 4]
        ]


def test_text_columns_are_strings():
    nodes = Graph()
    nodes.add_node(1, "a", properties={"s": "up", "ls": ["x", "y"], "m": {"k": "v"}})
    nodes.add_node(2, "b", properties={"s": "down"})
    nodes.node("a").add_metadata({"owner": "ops"})
    edges = Graph()
    edges.add_edge(
        1, "a", "b", properties={"s": "up", "ls": ["x", "y"], "m": {"k": "v"}}
    )
    edges.add_edge(2, "b", "c", properties={"s": "down"})
    edges.edge("a", "b").add_metadata({"owner": "ops"})

    for collection, id_column in [
        (nodes.nodes, "_node_id"),
        (edges.edges, "_src_node_id"),
    ]:
        updates, metadata = collection.to_arrow()
        # string views are converted, nested ones included, since pandas and pyarrow can't
        # filter, sort or print them right now
        assert updates.schema.field("s").type == pa.string()
        assert updates.schema.field("ls").type == pa.large_list(pa.string())
        assert updates.schema.field("m").type == pa.struct([("k", pa.string())])
        assert metadata.schema.field("owner").type == pa.string()
        assert updates.filter(pa.compute.equal(updates["s"], "up")).num_rows == 1

        updates, metadata = collection.to_df()
        str(updates), str(metadata)
        assert list(updates[updates["s"] == "up"][id_column]) == ["a"]
        assert list(updates.sort_values("s")["s"]) == ["down", "up"]


def test_reserved_property_names():
    # property names can't start with "_", so they never clash with the fixed columns
    g = Graph()
    with pytest.raises(Exception, match="reserved"):
        g.add_node(1, "a", properties={"_timestamp": 1})
    df = pd.DataFrame({"time": [1], "id": ["a"], "_layer": ["x"]})
    with pytest.raises(Exception, match="reserved"):
        g.load_nodes(data=df, time="time", id="id", properties=["_layer"])
    assert g.nodes.properties.keys() == []
    # the UI stores its settings under "_ui_", so those are allowed
    g.add_node(1, "a", properties={"_ui_style": 1})
    assert g.nodes.properties.keys() == ["_ui_style"]
