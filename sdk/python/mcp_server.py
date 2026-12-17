#!/usr/bin/env python3
"""Zero-dependency stdio MCP (Model Context Protocol) Vector Memory Server for vecdb + FStore.

Environment variables:
  VECDB_URL         Base HTTP URL of vector-server (default: http://127.0.0.1:8080)
  VECDB_TOKEN       Bearer API token (required unless --token is passed)
  VECDB_TENANT_ID   Optional X-Tenant-ID header for multi-tenant isolation
  VECDB_COLLECTION  Optional X-Collection header for multi-tenant collections
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

# Ensure sibling vectorstore package is importable when invoked directly as a script.
_SDK_ROOT = Path(__file__).resolve().parent
if str(_SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(_SDK_ROOT))

from vectorstore.http_client import AdminClient, VecDBHTTPError

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "vecdb-mcp-memory", "version": "1.0.0"}

TOOLS: List[Dict[str, Any]] = [
    {
        "name": "vecdb_upsert",
        "description": "Upsert a vector memory record with metadata payload into vecdb.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "Unique record ID"},
                "vector": {
                    "type": "array",
                    "items": {"type": "number"},
                    "description": "Dense embedding vector",
                },
                "payload": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                    "description": "String key/value metadata payload (indexed for filters & BM25)",
                },
                "request_id": {"type": "string", "description": "Optional idempotency key"},
            },
            "required": ["id", "vector"],
        },
    },
    {
        "name": "vecdb_upsert_batch",
        "description": "Batch upsert multiple vector records in one atomic group-commit HTTP call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string"},
                            "vector": {"type": "array", "items": {"type": "number"}},
                            "payload": {"type": "object", "additionalProperties": {"type": "string"}},
                            "request_id": {"type": "string"},
                        },
                        "required": ["id", "vector"],
                    },
                }
            },
            "required": ["items"],
        },
    },
    {
        "name": "vecdb_search",
        "description": "Search vecdb using dense vector ANN, pure BM25 full-text, or hybrid RRF fusion with rich metadata filter clauses.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "vector": {"type": "array", "items": {"type": "number"}},
                "query_text": {"type": "string", "description": "BM25 / hybrid text query"},
                "k": {"type": "integer", "minimum": 1, "maximum": 1000, "default": 10},
                "filter": {"type": "object", "additionalProperties": {"type": "string"}},
                "filter_clauses": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "field": {"type": "string"},
                            "op": {
                                "type": "string",
                                "enum": ["eq", "ne", "gt", "gte", "lt", "lte", "in", "contains", "prefix"],
                            },
                            "value": {"type": "string"},
                            "values": {"type": "array", "items": {"type": "string"}},
                        },
                        "required": ["field", "op"],
                    },
                },
                "text_fields": {"type": "array", "items": {"type": "string"}},
                "hybrid_alpha": {"type": "number", "minimum": 0, "maximum": 1},
                "rrf_k": {"type": "integer", "minimum": 1},
                "exact": {"type": "boolean"},
                "ef_search": {"type": "integer", "minimum": 0},
            },
        },
    },
    {
        "name": "vecdb_get",
        "description": "Fetch a single record by ID from vecdb.",
        "inputSchema": {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        },
    },
    {
        "name": "vecdb_delete",
        "description": "Delete a record by ID from vecdb.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "request_id": {"type": "string"},
            },
            "required": ["id"],
        },
    },
    {
        "name": "vecdb_overview",
        "description": "Inspect vecdb + FStore cluster health, partition lag, and live counts.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


class MCPServer:
    def __init__(self, client: AdminClient) -> None:
        self.client = client

    def _dispatch_tool(self, name: str, args: Dict[str, Any]) -> Any:
        if name == "vecdb_upsert":
            return self.client.put(
                args["id"],
                args["vector"],
                payload=args.get("payload"),
                request_id=args.get("request_id"),
            )
        if name == "vecdb_upsert_batch":
            return self.client.put_batch(args["items"])
        if name == "vecdb_search":
            return self.client.search(
                args.get("vector"),
                k=int(args.get("k", 10)),
                filter=args.get("filter"),
                filter_clauses=args.get("filter_clauses"),
                query_text=args.get("query_text"),
                text_fields=args.get("text_fields"),
                hybrid_alpha=args.get("hybrid_alpha"),
                rrf_k=args.get("rrf_k"),
                exact=bool(args.get("exact", False)),
                ef_search=int(args.get("ef_search", 0)),
            )
        if name == "vecdb_get":
            return self.client.get(args["id"])
        if name == "vecdb_delete":
            return self.client.delete(args["id"], request_id=args.get("request_id"))
        if name == "vecdb_overview":
            return self.client.overview()
        raise KeyError(f"unknown tool: {name}")

    def handle_message(self, msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        msg_id = msg.get("id")
        method = msg.get("method", "")
        params = msg.get("params") or {}

        # Notifications have no id and expect no response.
        if msg_id is None and method.startswith("notifications/"):
            return None

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": SERVER_INFO,
                },
            }
        if method == "ping":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {}}
        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}}
        if method == "tools/call":
            tool_name = params.get("name", "")
            arguments = params.get("arguments") or {}
            try:
                result = self._dispatch_tool(tool_name, arguments)
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                        "isError": False,
                    },
                }
            except (KeyError, ValueError, VecDBHTTPError, Exception) as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": f"error: {exc}"}],
                        "isError": True,
                    },
                }
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(self, stdin=None, stdout=None) -> None:
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
            else:
                resp = self.handle_message(msg)
            if resp is not None:
                out_stream.write(json.dumps(resp, ensure_ascii=False) + "\n")
                out_stream.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description="vecdb MCP stdio Vector Memory Server")
    parser.add_argument("--url", default=os.environ.get("VECDB_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--token", default=os.environ.get("VECDB_TOKEN", ""))
    parser.add_argument("--tenant-id", default=os.environ.get("VECDB_TENANT_ID", "") or None)
    parser.add_argument("--collection", default=os.environ.get("VECDB_COLLECTION", "") or None)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()
    if not args.token:
        sys.stderr.write("error: VECDB_TOKEN or --token is required\n")
        return 2
    client = AdminClient(
        args.url,
        args.token,
        timeout=args.timeout,
        tenant_id=args.tenant_id,
        collection=args.collection,
    )
    MCPServer(client).serve_stdio()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
