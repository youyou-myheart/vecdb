# Python SDK & MCP Vector Memory Server Guide

`sdk/python` provides both:
1. **Typed gRPC `Client`** (`vectorstore.Client`) with route-aware writes, `put_batch()`, and multi-tenant headers (`tenant_id`, `collection`).
2. **Zero-dependency HTTP `HTTPClient` & `AdminClient`** (`vectorstore.http_client`) using Python's standard library only — supporting batch writes (`/v1/records:batch`), rich metadata `filter_clauses`, BM25/Hybrid RRF search, FStore + vecdb control-plane operations, and API key rotation.
3. **Stdio MCP Vector Memory Server** (`sdk/python/mcp_server.py`) for direct integration with AI Agents (Claude Desktop, Cursor, Antigravity, etc.).

---

## 1. Python HTTP & Admin Client (Zero Dependencies)

```python
from vectorstore import AdminClient

client = AdminClient(
    "http://127.0.0.1:8080",
    token="your-bearer-token",
    tenant_id="acme",          # optional multi-tenant header
    collection="knowledge",    # optional collection header
)

# High-throughput batch upsert
client.put_batch([
    {"id": "doc-1", "vector": [0.9, 0.1, 0.0, 0.0], "payload": {"category": "rag", "price": "19.5", "body": "FStore Raft failover guide"}},
    {"id": "doc-2", "vector": [0.1, 0.9, 0.0, 0.0], "payload": {"category": "ops", "price": "89.0", "body": "Kubernetes Helm runbook"}},
])

# Hybrid Vector + BM25 RRF search with rich range/in/contains filter clauses
res = client.search(
    vector=[0.9, 0.1, 0.0, 0.0],
    query_text="FStore Raft failover",
    k=10,
    hybrid_alpha=0.5,
    rrf_k=60,
    filter_clauses=[
        {"field": "category", "op": "in", "values": ["rag", "ops"]},
        {"field": "price", "op": "lte", "value": "50"},
    ],
)

# Unified vecdb + FStore control-plane operations
print(client.overview())
print(client.fstore_overview())
client.config_set({"default_ef_search": 128})
client.fstore_fserver_drain("fserver-1", enabled=True)
```

---

## 2. MCP Vector Memory Server (`sdk/python/mcp_server.py`)

`mcp_server.py` implements standard stdio JSON-RPC 2.0 MCP (`2024-11-05`) with zero third-party dependencies.

### Exposed Tools
- `vecdb_upsert`: Upsert a single vector memory record with payload.
- `vecdb_upsert_batch`: Batch upsert multiple records in one call.
- `vecdb_search`: Dense ANN, pure BM25 full-text, or Hybrid RRF search with `filter_clauses`.
- `vecdb_get`: Fetch a record by ID.
- `vecdb_delete`: Delete a record by ID.
- `vecdb_overview`: Inspect cluster & FStore health and partition lag.

### Example MCP Client Configuration

```json
{
  "mcpServers": {
    "vecdb-memory": {
      "command": "python3",
      "args": ["/path/to/vecdb/sdk/python/mcp_server.py"],
      "env": {
        "VECDB_URL": "http://127.0.0.1:8080",
        "VECDB_TOKEN": "your-bearer-token",
        "VECDB_TENANT_ID": "default",
        "VECDB_COLLECTION": "agent-memory"
      }
    }
  }
}
```
