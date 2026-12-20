import os
import tempfile

import pytest

from raphtory import Graph
from raphtory.graphql import GraphServer


def test_copy_graph_fails_if_graph_not_found():
    work_dir = tempfile.mkdtemp()
    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        query = """mutation {
          copyGraph(
            path: "ben/g5",
            newPath: "g6",
          )
        }"""
        with pytest.raises(Exception) as excinfo:
            client.query(query)
        assert "Graph 'ben/g5' does not exist" in str(excinfo.value)


def test_copy_graph_fails_if_graph_with_same_name_already_exists():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "ben"), exist_ok=True)
    g.save_to_file(os.path.join(work_dir, "ben", "g5"))
    g.save_to_file(os.path.join(work_dir, "g6"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        query = """mutation {
          copyGraph(
            path: "ben/g5",
            newPath: "g6",
          )
        }"""
        with pytest.raises(Exception) as excinfo:
            client.query(query)
        assert "Graph 'g6' already exists" in str(excinfo.value)


def test_copy_graph_fails_if_graph_with_same_name_already_exists_at_same_namespace_as_graph():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "ben"), exist_ok=True)
    g.save_to_file(os.path.join(work_dir, "ben", "g5"))
    g.save_to_file(os.path.join(work_dir, "ben", "g6"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        query = """mutation {
          copyGraph(
            path: "ben/g5",
            newPath: "ben/g6",
          )
        }"""
        with pytest.raises(Exception) as excinfo:
            client.query(query)
        assert "Graph 'ben/g6' already exists" in str(excinfo.value)


def test_copy_graph_fails_if_graph_with_same_name_already_exists_at_diff_namespace_as_graph():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "ben"), exist_ok=True)
    os.makedirs(os.path.join(work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(work_dir, "ben", "g5"))
    g.save_to_file(os.path.join(work_dir, "shivam", "g6"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        query = """mutation {
          copyGraph(
            path: "ben/g5",
            newPath: "shivam/g6",
          )
        }"""
        with pytest.raises(Exception) as excinfo:
            client.query(query)
        assert "Graph 'shivam/g6' already exists" in str(excinfo.value)


def test_copy_graph_succeeds():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(work_dir, "shivam", "g3"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        # Assert if copy graph succeeds and old graph is retained
        query = """mutation {
          copyGraph(
            path: "shivam/g3",
            newPath: "g4",
          )
        }"""
        client.query(query)

        query = """{graph(path: "shivam/g3") { nodes {list {name}} }}"""
        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]

        query = """{graph(path: "g4") {
                nodes {list {name}}
            }}"""

        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]


def test_copy_graph_using_client_api_succeeds():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(work_dir, "shivam", "g3"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        # Assert if copy graph succeeds and old graph is retained
        client.copy_graph("shivam/g3", "ben/g4")

        query = """{graph(path: "shivam/g3") { nodes {list {name}} }}"""
        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]

        query = """{graph(path: "ben/g4") {
                nodes {list {name}}
            }}"""

        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]


def test_copy_graph_succeeds_at_same_namespace_as_graph():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "shivam"), exist_ok=True)

    g.save_to_file(os.path.join(work_dir, "shivam", "g3"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        # Assert if rename graph succeeds and old graph is deleted
        query = """mutation {
          copyGraph(
            path: "shivam/g3",
            newPath: "shivam/g4",
          )
        }"""
        client.query(query)

        query = """{graph(path: "shivam/g3") { nodes {list {name}} }}"""
        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]

        query = """{graph(path: "shivam/g4") {
                nodes {list {name}}
            }}"""

        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]


def test_copy_graph_succeeds_at_diff_namespace_as_graph():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(work_dir, "ben"), exist_ok=True)
    os.makedirs(os.path.join(work_dir, "shivam"), exist_ok=True)

    g.save_to_file(os.path.join(work_dir, "ben", "g3"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        # Assert if rename graph succeeds and old graph is deleted
        query = """mutation {
          copyGraph(
            path: "ben/g3",
            newPath: "shivam/g4",
          )
        }"""
        client.query(query)

        query = """{graph(path: "ben/g3") { nodes {list {name}} }}"""
        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]

        query = """{graph(path: "shivam/g4") {
                nodes {list {name}}
            }}"""

        result = client.query(query)
        assert result["graph"]["nodes"]["list"] == [
            {"name": "ben"},
            {"name": "hamza"},
            {"name": "haaroon"},
        ]


def test_copy_graph_using_client_api_replaces_only_with_overwrite():
    a = Graph()
    a.add_edge(1, "ben", "hamza")
    b = Graph()
    b.add_edge(1, "x", "y")
    b.add_edge(2, "y", "z")

    work_dir = tempfile.mkdtemp()
    a.save_to_file(os.path.join(work_dir, "a"))
    b.save_to_file(os.path.join(work_dir, "b"))

    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        with pytest.raises(Exception) as excinfo:
            client.copy_graph("a", "b")
        assert "already exists" in str(excinfo.value)
        result = client.query("""{graph(path: "b") {nodes {list {name}}}}""")
        assert len(result["graph"]["nodes"]["list"]) == 3

        client.copy_graph("a", "b", overwrite=True)
        result = client.query("""{graph(path: "b") {nodes {list {name}}}}""")
        assert result["graph"]["nodes"]["list"] == [{"name": "ben"}, {"name": "hamza"}]

        result = client.query("""{graph(path: "a") {nodes {list {name}}}}""")
        assert len(result["graph"]["nodes"]["list"]) == 2
