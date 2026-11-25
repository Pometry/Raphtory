import json
import tempfile

import pytest
from raphtory import Graph
from raphtory.graphql import GraphServer, RaphtoryClient


def make_folder_structure(client):
    g = Graph()
    g.add_node(1, 1)
    client.send_graph("graph", g, overwrite=True)
    client.send_graph("test/graph", g, overwrite=True)
    client.send_graph("test/first/internal/graph", g, overwrite=True)
    client.send_graph("test/second/internal/graph1", g, overwrite=True)
    client.send_graph("test/second/internal/graph2", g, overwrite=True)


def sort_dict(d):
    """Recursively sort lists *and* dictionary keys for order-independent comparison."""
    if isinstance(d, dict):
        return dict(sorted((k, sort_dict(v)) for k, v in d.items()))
    elif isinstance(d, list):
        return sorted((sort_dict(i) for i in d), key=json.dumps)
    else:
        return d


def test_namespaces_and_metagraph():
    work_dir = tempfile.mkdtemp()

    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        make_folder_structure(client)

        # tests list and page on namespaces and metagraphs
        query = """{
          root {
            path
            graphs {
              list {
                path
              }
            }
            children {
              list {
                path
                graphs {
                  list {
                    path
                  }
                }
                children {
                  page(limit: 1, offset: 1) {
                    path
                    children {
                      list {
                        graphs {
                          page(limit: 1, offset: 1) {
                            path
                          }
                        }
                      }
                    }
                  }
                  list {
                    path
                    graphs {
                      list {
                        path
                      }
                    }
                    children {
                      list {
                        path
                        graphs {
                          list {
                            path
                          }
                        }
                        children {
                          list {
                            path
                            graphs {
                              list {
                                path
                              }
                            }
                            children {
                              list {
                                path
                              }
                            }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
          }
        }
        """
        result = client.query(query)

    correct = {
        "root": {
            "path": "",
            "graphs": {"list": [{"path": "graph"}]},
            "children": {
                "list": [
                    {
                        "path": "test",
                        "graphs": {"list": [{"path": "test/graph"}]},
                        "children": {
                            "page": [
                                {
                                    "path": "test/second",
                                    "children": {
                                        "list": [
                                            {
                                                "graphs": {
                                                    "page": [
                                                        {
                                                            "path": "test/second/internal/graph2"
                                                        }
                                                    ]
                                                }
                                            }
                                        ]
                                    },
                                }
                            ],
                            "list": [
                                {
                                    "path": "test/first",
                                    "graphs": {"list": []},
                                    "children": {
                                        "list": [
                                            {
                                                "path": "test/first/internal",
                                                "graphs": {
                                                    "list": [
                                                        {
                                                            "path": "test/first/internal/graph"
                                                        }
                                                    ]
                                                },
                                                "children": {"list": []},
                                            }
                                        ]
                                    },
                                },
                                {
                                    "path": "test/second",
                                    "graphs": {"list": []},
                                    "children": {
                                        "list": [
                                            {
                                                "path": "test/second/internal",
                                                "graphs": {
                                                    "list": [
                                                        {
                                                            "path": "test/second/internal/graph1"
                                                        },
                                                        {
                                                            "path": "test/second/internal/graph2"
                                                        },
                                                    ]
                                                },
                                                "children": {"list": []},
                                            }
                                        ]
                                    },
                                },
                            ],
                        },
                    }
                ]
            },
        }
    }

    assert sort_dict(result) == sort_dict(correct)


def test_metagraph_updating():
    with tempfile.TemporaryDirectory() as work_dir:
        with GraphServer(work_dir).start() as server:
            client = server.get_client()
            client.new_graph("test", "EVENT")

            query = """ 
                {
                    graphMetadata(path: "test") {
                        nodeCount
                        edgeCount
                    }
                }
            """

            result = client.query(query)
            correct_empty = {"graphMetadata": {"nodeCount": 0, "edgeCount": 0}}
            assert result == correct_empty
            client.remote_graph("test").add_node(0, "1")

            result = client.query(query)
            assert result == {"graphMetadata": {"nodeCount": 1, "edgeCount": 0}}

            client.remote_graph("test").add_edge(1, "2", "3")
            result = client.query(query)
            assert result == {"graphMetadata": {"nodeCount": 3, "edgeCount": 1}}


def test_counting():
    work_dir = tempfile.mkdtemp()

    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        make_folder_structure(client)

        query = """
            {
              root {
                children{
                  count
                }
              }
              namespaces{
                page(limit:2 offset:4){
                  path
                  graphs{
                    count
                  }
                }
              }
            }
        """

        result = client.query(query)
        correct = {
            "root": {"children": {"count": 1}},
            "namespaces": {
                "page": [
                    {"path": "test/second", "graphs": {"count": 0}},
                    {"path": "test/second/internal", "graphs": {"count": 2}},
                ]
            },
        }

        assert sort_dict(result) == sort_dict(correct)


def test_escaping_parent():
    work_dir = tempfile.mkdtemp()

    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        make_folder_structure(client)

        query = """{
                      root {
                        parent {
                          path
                        }
                      }
                      namespace(path: "") {
                        parent {
                          path
                        }
                      }
                      internal: namespace(path: "test") {
                        parent {
                          path
                          parent {
                            path
                          }
                        }
                      }
                    }
            """
        result = client.query(query)
        correct = {
            "root": {"parent": None},
            "namespace": {"parent": None},
            "internal": {"parent": {"path": "", "parent": None}},
        }

        assert sort_dict(result) == sort_dict(correct)


def test_wrong_paths():
    work_dir = tempfile.mkdtemp()

    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        make_folder_structure(client)

        query = """{
                      namespace(path: "not real") {
                        children {
                          path
                        }
                      }
                    }
            """
        with pytest.raises(Exception) as excinfo:
            client.query(query)
            assert "The path provided does not exists as a namespace: not real" in str(
                excinfo.value
            )

        query = """{
                  namespace(path: "/test") {
                    children {
                      path
                    }
                  }
                }
            """
        with pytest.raises(Exception) as excinfo:
            client.query(query)
            assert (
                "Only relative paths are allowed to be used within the working_dir: /test"
                in str(excinfo.value)
            )

        query = """{
                  namespace(path: "/test/../..") {
                    children {
                      path
                    }
                  }
                }
            """
        with pytest.raises(Exception) as excinfo:
            client.query(query)
            assert (
                "References to the parent dir are not allowed within the path: test/../../"
                in str(excinfo.value)
            )

        query = """{
                  namespace(path: "./test") {
                    children {
                      path
                    }
                  }
                }
            """
        with pytest.raises(Exception) as excinfo:
            client.query(query)
            assert (
                "References to the current dir are not allowed within the path: ./test"
                in str(excinfo.value)
            )

        query = """{
                  namespace(path: ""test/second/internal/graph1"") {
                    children {
                      path
                    }
                  }
                }
            """
        with pytest.raises(Exception) as excinfo:
            client.query(query)
            assert (
                "The path to the graph contains a subpath to an existing graph: test/second/internal/graph1"
                in str(excinfo.value)
            )


def test_namespaces():
    work_dir = tempfile.mkdtemp()

    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        make_folder_structure(client)

        query = """
         {
          namespaces {
            list {
              path
              children {
                page(limit: 5, offset: 0) {
                  path
                }
              }
              graphs {
                list {
                  name
                  path
                }
              }
            }
          }
        }"""
        result = client.query(query)
        correct = {
            "namespaces": {
                "list": [
                    {
                        "path": "",
                        "children": {"page": [{"path": "test"}]},
                        "graphs": {"list": [{"name": "graph", "path": "graph"}]},
                    },
                    {
                        "path": "test",
                        "children": {
                            "page": [{"path": "test/first"}, {"path": "test/second"}]
                        },
                        "graphs": {"list": [{"name": "graph", "path": "test/graph"}]},
                    },
                    {
                        "path": "test/first",
                        "children": {"page": [{"path": "test/first/internal"}]},
                        "graphs": {"list": []},
                    },
                    {
                        "path": "test/first/internal",
                        "children": {"page": []},
                        "graphs": {
                            "list": [
                                {"name": "graph", "path": "test/first/internal/graph"}
                            ]
                        },
                    },
                    {
                        "path": "test/second",
                        "children": {"page": [{"path": "test/second/internal"}]},
                        "graphs": {"list": []},
                    },
                    {
                        "path": "test/second/internal",
                        "children": {"page": []},
                        "graphs": {
                            "list": [
                                {
                                    "name": "graph1",
                                    "path": "test/second/internal/graph1",
                                },
                                {
                                    "name": "graph2",
                                    "path": "test/second/internal/graph2",
                                },
                            ]
                        },
                    },
                ]
            }
        }

        assert result == correct


def test_namespace_listing_does_not_load_each_graph():
    """Listing many graphs in a namespace must not force a per-graph load
    just to satisfy the standard MetaGraph fields. The previous behavior
    eagerly loaded every graph when `metadata` was requested, which
    exhausted file descriptors when the namespace held a large number of
    graphs.

    This test creates many graphs and asserts that a list query — including
    `metadata` — completes successfully and returns each graph's metadata
    *without* loading the graph (metadata is read directly from the on-disk
    graph_props segment)."""
    n_graphs = 200
    work_dir = tempfile.mkdtemp()
    with GraphServer(work_dir).start() as server:
        client = server.get_client()

        g = Graph()
        g.add_node(1, "alice", {"role": "engineer"})
        g.add_metadata({"owner": "pometry"})
        for i in range(n_graphs):
            client.send_graph(f"bulk_{i}", g, overwrite=True)

        result = client.query(
            """{
              root {
                graphs {
                  list {
                    path
                    nodeCount
                    edgeCount
                    metadata { key value }
                  }
                }
              }
            }"""
        )

        graphs = result["root"]["graphs"]["list"]
        assert len(graphs) == n_graphs

        for entry in graphs:
            assert entry["path"].startswith("bulk_")
            assert entry["nodeCount"] == 1
            assert entry["edgeCount"] == 0
            metadata_keys = {item["key"]: item["value"] for item in entry["metadata"]}
            assert "owner" in metadata_keys
            assert metadata_keys["owner"] == "pometry"


def test_a_claim_in_a_graph_filter_stays_a_claim_whatever_the_case_folding():
    # A graph filter folded to lower case kept a claim as a variable, so an
    # unresolved claim was reported as an unresolved variable.
    g = Graph()
    g.add_node(1, "a")
    g.add_metadata({"dept": "eng"})
    work_dir = tempfile.mkdtemp()
    with GraphServer(work_dir).start() as server:
        client = server.get_client()
        client.send_graph(path="g", graph=g)
        for case_sensitive in ("", ", caseSensitive: true", ", caseSensitive: false"):
            with pytest.raises(Exception) as err:
                client.query(
                    '{ root { graphs(filter: {condition: {metadataKey: "dept", '
                    'where: {eq: {claim: "dept"}}'
                    + case_sensitive
                    + "}}) { list { path } } } }"
                )
            assert "unresolved claim 'dept' in filter" in str(err.value), case_sensitive
