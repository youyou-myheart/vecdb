import io
import json
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SDK_ROOT = Path(__file__).resolve().parents[1]
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from mcp_server import MCPServer
from vectorstore.http_client import AdminClient, HTTPClient, VecDBHTTPError


class _MockVecDBHandler(BaseHTTPRequestHandler):
    recorded = []

    def log_message(self, format, *args):
        return

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return None
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def _send_json(self, code, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle(self, method):
        body = self._read_json()
        self.recorded.append(
            {
                "method": method,
                "path": self.path,
                "auth": self.headers.get("Authorization"),
                "tenant": self.headers.get("X-Tenant-ID"),
                "collection": self.headers.get("X-Collection"),
                "body": body,
            }
        )
        if self.headers.get("Authorization") != "Bearer test-token":
            self._send_json(401, {"error": "unauthorized"})
            return
        if self.path == "/v1/records:batch" and method == "POST":
            self._send_json(200, {"count": len(body["items"]), "durable": True})
            return
        if self.path == "/v1/search" and method == "POST":
            self._send_json(
                200,
                {
                    "hits": [
                        {"id": "doc-1", "revision": 2, "distance": 0.12, "payload": {"title": "rag"}}
                    ]
                },
            )
            return
        if self.path.startswith("/v1/records/"):
            rec_id = self.path.split("/v1/records/", 1)[1].split("?", 1)[0]
            self._send_json(200, {"id": rec_id, "revision": 1, "durable": True})
            return
        if self.path == "/v1/admin/overview":
            self._send_json(200, {"healthy": True, "live_records": 42})
            return
        if self.path == "/v1/admin/config" and method == "PATCH":
            self._send_json(200, {"default_ef_search": body.get("default_ef_search", 64)})
            return
        if self.path == "/v1/admin/fstore/server/state" and method == "POST":
            self._send_json(200, {"server_id": body["server_id"], "disabled": body["disabled"]})
            return
        if self.path == "/v1/tenants/t1/keys/rotate" and method == "POST":
            self._send_json(200, {"key_id": "k2", "secret": "new-secret", "revoked_key_id": body["old_key_id"]})
            return
        self._send_json(200, {"ok": True, "path": self.path})

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def do_PUT(self):
        self._handle("PUT")

    def do_PATCH(self):
        self._handle("PATCH")

    def do_DELETE(self):
        self._handle("DELETE")


class AdminAndMCPTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _MockVecDBHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _MockVecDBHandler.recorded.clear()

    def test_http_client_batch_hybrid_and_multitenant_headers(self):
        client = HTTPClient(self.base_url, "test-token", tenant_id="acme", collection="docs")
        res = client.put_batch(
            [
                {"id": "a", "vector": [1.0, 0.0], "payload": {"price": "25"}},
                {"id": "b", "vector": [0.0, 1.0], "payload": {"price": "80"}},
            ]
        )
        self.assertEqual(res["count"], 2)
        last = _MockVecDBHandler.recorded[-1]
        self.assertEqual(last["tenant"], "acme")
        self.assertEqual(last["collection"], "docs")
        self.assertEqual(len(last["body"]["items"]), 2)

        hits = client.search(
            [1.0, 0.0],
            k=5,
            query_text="fstore raft",
            filter_clauses=[{"field": "price", "op": "lte", "value": "50"}],
            hybrid_alpha=0.6,
            rrf_k=60,
        )
        self.assertEqual(hits["hits"][0]["id"], "doc-1")
        search_req = _MockVecDBHandler.recorded[-1]["body"]
        self.assertEqual(search_req["query_text"], "fstore raft")
        self.assertEqual(search_req["filter_clauses"][0]["op"], "lte")
        self.assertAlmostEqual(search_req["hybrid_alpha"], 0.6)

    def test_admin_client_ops_and_key_rotation(self):
        admin = AdminClient(self.base_url, "test-token")
        ov = admin.overview()
        self.assertTrue(ov["healthy"])
        cfg = admin.config_set({"default_ef_search": 128})
        self.assertEqual(cfg["default_ef_search"], 128)
        drain = admin.fstore_fserver_drain("s0", enabled=True)
        self.assertTrue(drain["disabled"])
        rot = admin.rotate_tenant_key("t1", old_key_id="k1")
        self.assertEqual(rot["revoked_key_id"], "k1")

        bad = AdminClient(self.base_url, "wrong-token")
        with self.assertRaises(VecDBHTTPError) as ctx:
            bad.overview()
        self.assertEqual(ctx.exception.status, 401)

    def test_mcp_stdio_jsonrpc_flow(self):
        admin = AdminClient(self.base_url, "test-token", tenant_id="agent-mem")
        mcp = MCPServer(admin)
        requests = "\n".join(
            [
                json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
                json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "vecdb_upsert",
                            "arguments": {"id": "mem-1", "vector": [0.1, 0.9], "payload": {"topic": "ops"}},
                        },
                    }
                ),
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {
                            "name": "vecdb_search",
                            "arguments": {"query_text": "ops", "k": 3},
                        },
                    }
                ),
            ]
        ) + "\n"
        out = io.StringIO()
        mcp.serve_stdio(stdin=io.StringIO(requests), stdout=out)
        responses = [json.loads(line) for line in out.getvalue().strip().splitlines()]
        self.assertEqual(len(responses), 4)
        self.assertEqual(responses[0]["result"]["serverInfo"]["name"], "vecdb-mcp-memory")
        tool_names = [t["name"] for t in responses[1]["result"]["tools"]]
        self.assertIn("vecdb_upsert_batch", tool_names)
        self.assertIn("vecdb_search", tool_names)
        self.assertFalse(responses[2]["result"]["isError"])
        self.assertFalse(responses[3]["result"]["isError"])
        search_payload = json.loads(responses[3]["result"]["content"][0]["text"])
        self.assertEqual(search_payload["hits"][0]["id"], "doc-1")


if __name__ == "__main__":
    unittest.main()
