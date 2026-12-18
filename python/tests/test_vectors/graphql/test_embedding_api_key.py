"""Callers bringing their own embedding API key in the `x-embedding-api-key` header.

The mock embeddings API below answers only requests that carry `KEY`, so every embedding call the
server makes (vectorising, query search, re-embedding after a mutation) succeeds only if the
caller's key reached it. Search strings are never ones already embedded, so the embedding cache
cannot answer them without a call.
"""

import json
import tempfile
import threading
import urllib.request
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from raphtory.graphql import GraphServer

from helpers import contents, query_failed, search_query, seed, vectorise_query

KEY = "caller-key"
EMBEDDING_PORT = 7342
SERVER_PORT = 1752


class KeyCheckingEmbeddings(BaseHTTPRequestHandler):
    """OpenAI-compatible `/embeddings` that rejects any request not authorised with `KEY`."""

    def do_POST(self):
        if self.headers.get("Authorization") != f"Bearer {KEY}":
            self._reply(401, {"error": {"message": "invalid key", "type": "auth"}})
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        texts = json.loads(body)["input"]
        data = [
            {
                "object": "embedding",
                "index": i,
                "embedding": [t.count("a"), t.count("b")],
            }
            for i, t in enumerate(texts)
        ]
        usage = {"prompt_tokens": 0, "total_tokens": 0}
        self._reply(200, {"object": "list", "data": data, "model": "", "usage": usage})

    def _reply(self, status: int, payload: dict):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@contextmanager
def key_checking_embeddings():
    server = ThreadingHTTPServer(("127.0.0.1", EMBEDDING_PORT), KeyCheckingEmbeddings)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield
    finally:
        server.shutdown()
        server.server_close()


def vectorise(path: str) -> str:
    return vectorise_query(path, port=EMBEDDING_PORT)


def test_client_key_vectorises_searches_and_reembeds():
    work_dir = tempfile.TemporaryDirectory()
    with key_checking_embeddings(), GraphServer(work_dir.name).start() as server:
        client = server.get_client().with_embedding_api_key(KEY)
        seed(client, "g", ["aab", "bbb"])

        client.query(vectorise("g"))
        assert contents(client, "g", "abab") == ["aab", "bbb"]

        client.remote_graph("g").add_node(3, "aaa", {"doc": "aaa"})
        assert contents(client, "g", "aaaa") == ["aaa", "aab", "bbb"]


def test_without_the_key_embedding_calls_fail():
    work_dir = tempfile.TemporaryDirectory()
    with key_checking_embeddings(), GraphServer(work_dir.name).start() as server:
        client = server.get_client()
        seed(client, "g", ["aab", "bbb"])
        assert query_failed(client, vectorise("g"))

        client.with_embedding_api_key(KEY).query(vectorise("g"))
        assert query_failed(client, search_query("g", "abab"))


def test_reloaded_index_is_searchable_with_the_client_key():
    # the server holds no key of its own, so loading the index must not need one
    work_dir = tempfile.TemporaryDirectory()
    with key_checking_embeddings():
        with GraphServer(work_dir.name).start() as server:
            client = server.get_client().with_embedding_api_key(KEY)
            seed(client, "g", ["aab", "bbb"])
            client.query(vectorise("g"))

        with GraphServer(work_dir.name).start() as server:
            client = server.get_client().with_embedding_api_key(KEY)
            assert contents(client, "g", "abba") == ["aab", "bbb"]


def test_header_set_explicitly_on_the_request():
    work_dir = tempfile.TemporaryDirectory()
    with key_checking_embeddings(), GraphServer(work_dir.name).start(
        port=SERVER_PORT
    ) as server:
        seed(server.get_client(), "g", ["aab", "bbb"])

        def post(query: str) -> dict:
            request = urllib.request.Request(
                f"http://localhost:{SERVER_PORT}/",
                data=json.dumps({"query": query}).encode(),
                headers={
                    "content-type": "application/json",
                    "x-embedding-api-key": KEY,
                },
            )
            with urllib.request.urlopen(request) as response:
                return json.load(response)

        assert "errors" not in post(vectorise("g"))
        graph = post(search_query("g", "abab"))["data"]["vectorisedGraph"]
        docs = graph["nodesBySimilarity"]["getDocuments"]
        assert sorted(d["content"] for d in docs) == ["aab", "bbb"]
