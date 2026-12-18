import os
import tempfile

from raphtory import Graph
from raphtory.graphql import GraphServer
import pytest


def test_upload_graph_with_graph():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    tmp_work_dir = tempfile.mkdtemp()
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        client.upload_graph(path="g", graph=g)


def test_upload_graph_with_path():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    tmp_dir = tempfile.mkdtemp()
    g_file_path = tmp_dir + "/g"
    g.save_to_file(g_file_path)

    tmp_work_dir = tempfile.mkdtemp()
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        client.upload_graph(path="g", graph=g_file_path, overwrite=False)

        query = """{graph(path: "g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [{"name": "ben"}, {"name": "hamza"}, {"name": "haaroon"}]
                }
            }
        }


def test_upload_graph_with_zip():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    tmp_dir = tempfile.mkdtemp()
    g_file_path = tmp_dir + "/g"
    g.save_to_zip(g_file_path)

    tmp_work_dir = tempfile.mkdtemp()
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        client.upload_graph(path="g", graph=g_file_path, overwrite=False)

        query = """{graph(path: "g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [{"name": "ben"}, {"name": "hamza"}, {"name": "haaroon"}]
                }
            }
        }


def test_upload_graph_with_graph_fails_if_graph_exists():
    tmp_work_dir = tempfile.mkdtemp()

    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    g.save_to_file(os.path.join(tmp_work_dir, "g"))

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        with pytest.raises(Exception) as excinfo:
            client.upload_graph(path="g", graph=g)
        assert "Graph 'g' already exists" in str(excinfo.value)


def test_upload_graph_with_zip_fails_if_graph_exists():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    tmp_dir = tempfile.mkdtemp()
    g_file_path = tmp_dir + "/g"
    g.save_to_zip(g_file_path)

    tmp_work_dir = tempfile.mkdtemp()
    g.save_to_file(os.path.join(tmp_work_dir, "g"))
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        with pytest.raises(Exception) as excinfo:
            client.upload_graph(path="g", graph=g_file_path)
        assert "Graph 'g' already exists" in str(excinfo.value)


def test_upload_graph_with_graph_overwrites_existing_graph():
    tmp_work_dir = tempfile.mkdtemp()

    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()

        client.upload_graph(path="g", graph=g)

        g = Graph()
        g.add_edge(1, "ben", "hamza")
        g.add_edge(2, "haaroon", "hamza")
        g.add_edge(3, "ben", "haaroon")
        g.add_edge(4, "ben", "shivam")
        client.upload_graph(path="g", graph=g, overwrite=True)

        query = """{graph(path: "g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [
                        {"name": "ben"},
                        {"name": "hamza"},
                        {"name": "haaroon"},
                        {"name": "shivam"},
                    ]
                }
            }
        }


def test_upload_graph_with_zip_overwrites_existing_graph():
    tmp_work_dir = tempfile.mkdtemp()
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    g.save_to_file(os.path.join(tmp_work_dir, "g"))

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()

        g = Graph()
        g.add_edge(1, "ben", "hamza")
        g.add_edge(2, "haaroon", "hamza")
        g.add_edge(3, "ben", "haaroon")
        g.add_edge(4, "ben", "shivam")
        tmp_dir = tempfile.mkdtemp()
        g_file_path = tmp_dir + "/g"
        g.save_to_zip(g_file_path)

        client.upload_graph(path="g", graph=g_file_path, overwrite=True)

        query = """{graph(path: "g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [
                        {"name": "ben"},
                        {"name": "hamza"},
                        {"name": "haaroon"},
                        {"name": "shivam"},
                    ]
                }
            }
        }


def test_upload_graph_with_graph_to_namespace():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")

    tmp_work_dir = tempfile.mkdtemp()
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        client.upload_graph(path="shivam/g", graph=g)


def test_upload_graph_with_zip_to_namespace():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    tmp_dir = tempfile.mkdtemp()
    g_file_path = tmp_dir + "/g"
    g.save_to_zip(g_file_path)

    tmp_work_dir = tempfile.mkdtemp()
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        client.upload_graph(path="shivam/g", graph=g_file_path, overwrite=False)

        query = """{graph(path: "shivam/g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [{"name": "ben"}, {"name": "hamza"}, {"name": "haaroon"}]
                }
            }
        }
        g2 = client.receive_graph("shivam/g")
    assert g2.has_node("ben")


def test_upload_graph_with_graph_to_namespace_fails_if_graph_exists():
    tmp_work_dir = tempfile.mkdtemp()

    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    os.makedirs(os.path.join(tmp_work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(tmp_work_dir, "shivam", "g"))

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        with pytest.raises(Exception) as excinfo:
            client.upload_graph(path="shivam/g", graph=g)
        assert "Graph 'shivam/g' already exists" in str(excinfo.value)


def test_upload_graph_with_zip_to_namespace_fails_if_graph_exists():
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    tmp_dir = tempfile.mkdtemp()
    g_file_path = tmp_dir + "/g"
    g.save_to_zip(g_file_path)

    tmp_work_dir = tempfile.mkdtemp()
    os.makedirs(os.path.join(tmp_work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(tmp_work_dir, "shivam", "g"))
    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()
        with pytest.raises(Exception) as excinfo:
            client.upload_graph(path="shivam/g", graph=g_file_path, overwrite=False)
        assert "Graph 'shivam/g' already exists" in str(excinfo.value)


def test_upload_graph_with_graph_to_namespace_overwrites_existing_graph():
    tmp_work_dir = tempfile.mkdtemp()

    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    os.makedirs(os.path.join(tmp_work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(tmp_work_dir, "shivam", "g"))

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()

        g = Graph()
        g.add_edge(1, "ben", "hamza")
        g.add_edge(2, "haaroon", "hamza")
        g.add_edge(3, "ben", "haaroon")
        g.add_edge(4, "ben", "shivam")
        client.upload_graph(path="shivam/g", graph=g, overwrite=True)

        query = """{graph(path: "shivam/g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [
                        {"name": "ben"},
                        {"name": "hamza"},
                        {"name": "haaroon"},
                        {"name": "shivam"},
                    ]
                }
            }
        }


def test_upload_graph_with_zip_to_namespace_overwrites_existing_graph():
    tmp_work_dir = tempfile.mkdtemp()
    g = Graph()
    g.add_edge(1, "ben", "hamza")
    g.add_edge(2, "haaroon", "hamza")
    g.add_edge(3, "ben", "haaroon")
    os.makedirs(os.path.join(tmp_work_dir, "shivam"), exist_ok=True)
    g.save_to_file(os.path.join(tmp_work_dir, "shivam", "g"))

    with GraphServer(tmp_work_dir).start() as server:
        client = server.get_client()

        g = Graph()
        g.add_edge(1, "ben", "hamza")
        g.add_edge(2, "haaroon", "hamza")
        g.add_edge(3, "ben", "haaroon")
        g.add_edge(4, "ben", "shivam")
        tmp_dir = tempfile.mkdtemp()
        g_file_path = tmp_dir + "/g"
        g.save_to_zip(g_file_path)

        client.upload_graph(path="shivam/g", graph=g_file_path, overwrite=True)

        query = """{graph(path: "shivam/g") {nodes {list {name}}}}"""
        assert client.query(query) == {
            "graph": {
                "nodes": {
                    "list": [
                        {"name": "ben"},
                        {"name": "hamza"},
                        {"name": "haaroon"},
                        {"name": "shivam"},
                    ]
                }
            }
        }
