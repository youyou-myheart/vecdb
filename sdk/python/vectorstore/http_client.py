"""Zero-dependency HTTP data-plane and control-plane clients for vecdb + FStore."""

from __future__ import annotations

import json
import math
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Dict, Iterable, Iterator, List, Optional


class VecDBHTTPError(RuntimeError):
    """Raised when the vecdb HTTP API returns a non-2xx response."""

    def __init__(self, status: int, body: str, payload: Any = None) -> None:
        self.status = status
        self.body = body
        self.payload = payload
        super().__init__(f"HTTP {status}: {body}")


class HTTPClient:
    """Data-plane HTTP client supporting batch writes, hybrid search, rich filters, and multi-tenancy."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout: float = 30.0,
        tenant_id: Optional[str] = None,
        collection: Optional[str] = None,
    ) -> None:
        if not base_url or not token or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("base_url, token, and positive timeout are required")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout
        self.tenant_id = tenant_id
        self.collection = collection

    def _headers(self, *, extra: Optional[Dict[str, str]] = None, has_body: bool = False) -> Dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }
        if has_body:
            headers["Content-Type"] = "application/json"
        if self.tenant_id:
            headers["X-Tenant-ID"] = self.tenant_id
        if self.collection:
            headers["X-Collection"] = self.collection
        if extra:
            headers.update(extra)
        return headers

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        params: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Any:
        duration = self.timeout if timeout is None else timeout
        if not math.isfinite(duration) or duration <= 0:
            raise ValueError("timeout must be positive")
        url = self.base_url + path
        if params:
            q = {k: str(v) for k, v in params.items() if v is not None and v != ""}
            if q:
                url += "?" + urllib.parse.urlencode(q)
        raw_body = None
        if body is not None:
            raw_body = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=raw_body,
            headers=self._headers(extra=headers, has_body=raw_body is not None),
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=duration) as resp:
                data = resp.read().decode("utf-8")
                if not data:
                    return {}
                try:
                    return json.loads(data)
                except json.JSONDecodeError:
                    return {"raw": data}
        except urllib.error.HTTPError as err:
            raw = err.read().decode("utf-8", errors="replace")
            parsed = None
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                pass
            raise VecDBHTTPError(err.code, raw, parsed) from err

    def health(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/healthz", timeout=timeout)

    def ready(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/readyz", timeout=timeout)

    def put(
        self,
        record_id: str,
        vector: List[float],
        *,
        payload: Optional[Dict[str, str]] = None,
        request_id: Optional[str] = None,
        expected_revision: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        body: Dict[str, Any] = {
            "vector": list(vector),
            "payload": payload or {},
            "request_id": request_id or f"req-{uuid.uuid4().hex}",
        }
        if expected_revision is not None:
            body["expected_revision"] = expected_revision
        encoded_id = urllib.parse.quote(record_id, safe="")
        return self._request("PUT", f"/v1/records/{encoded_id}", body=body, timeout=timeout)

    def put_batch(
        self,
        items: Iterable[Dict[str, Any]],
        *,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Batch upsert records via POST /v1/records:batch."""
        normalized: List[Dict[str, Any]] = []
        for idx, item in enumerate(items):
            rec_id = item.get("id")
            if not rec_id:
                raise ValueError(f"items[{idx}] missing required 'id'")
            entry: Dict[str, Any] = {
                "id": rec_id,
                "vector": list(item["vector"]),
                "payload": dict(item.get("payload") or {}),
                "request_id": item.get("request_id") or f"batch-{uuid.uuid4().hex}-{idx}",
            }
            if item.get("expected_revision") is not None:
                entry["expected_revision"] = item["expected_revision"]
            normalized.append(entry)
        return self._request("POST", "/v1/records:batch", body={"items": normalized}, timeout=timeout)

    def get(self, record_id: str, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        encoded_id = urllib.parse.quote(record_id, safe="")
        return self._request("GET", f"/v1/records/{encoded_id}", timeout=timeout)

    def delete(
        self,
        record_id: str,
        *,
        request_id: Optional[str] = None,
        expected_revision: Optional[int] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        encoded_id = urllib.parse.quote(record_id, safe="")
        body: Dict[str, Any] = {"request_id": request_id or f"del-{uuid.uuid4().hex}"}
        if expected_revision is not None:
            body["expected_revision"] = expected_revision
        return self._request("DELETE", f"/v1/records/{encoded_id}", body=body, timeout=timeout)

    def list_records(
        self,
        *,
        limit: int = 100,
        cursor: str = "",
        include_deleted: bool = False,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {"limit": limit}
        if cursor:
            params["cursor"] = cursor
        if include_deleted:
            params["include_deleted"] = "true"
        return self._request("GET", "/v1/records", params=params, timeout=timeout)

    def iter_records(
        self,
        *,
        limit: int = 100,
        include_deleted: bool = False,
        timeout: Optional[float] = None,
    ) -> Iterator[Dict[str, Any]]:
        cursor = ""
        while True:
            page = self.list_records(limit=limit, cursor=cursor, include_deleted=include_deleted, timeout=timeout)
            for rec in page.get("records", []):
                yield rec
            cursor = page.get("next_cursor") or ""
            if not cursor:
                return

    def search(
        self,
        vector: Optional[List[float]] = None,
        *,
        k: int = 10,
        filter: Optional[Dict[str, str]] = None,
        filter_clauses: Optional[List[Dict[str, Any]]] = None,
        query_text: Optional[str] = None,
        text_fields: Optional[List[str]] = None,
        hybrid_alpha: Optional[float] = None,
        rrf_k: Optional[int] = None,
        exact: bool = False,
        ef_search: int = 0,
        index_partitions: Optional[List[str]] = None,
        min_visible: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        body: Dict[str, Any] = {"k": k}
        if vector is not None:
            body["vector"] = list(vector)
        if filter:
            body["filter"] = dict(filter)
        if filter_clauses:
            body["filter_clauses"] = list(filter_clauses)
        if query_text:
            body["query_text"] = query_text
        if text_fields:
            body["text_fields"] = list(text_fields)
        if hybrid_alpha is not None:
            body["hybrid_alpha"] = hybrid_alpha
        if rrf_k is not None:
            body["rrf_k"] = rrf_k
        if exact:
            body["exact"] = True
        if ef_search:
            body["ef_search"] = ef_search
        if index_partitions:
            body["index_partitions"] = list(index_partitions)
        if min_visible:
            body["min_visible"] = dict(min_visible)
        return self._request("POST", "/v1/search", body=body, timeout=timeout)


class AdminClient(HTTPClient):
    """Unified control-plane HTTP client for vecdb + FStore admin endpoints."""

    def overview(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/overview", timeout=timeout)

    def partitions(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/partitions", timeout=timeout)

    def partition_sync(self, partition_id: Any, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        pid = urllib.parse.quote(str(partition_id), safe="")
        return self._request("POST", f"/v1/admin/partitions/{pid}/sync", body={}, timeout=timeout)

    def partition_checkpoint(self, partition_id: Any, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        pid = urllib.parse.quote(str(partition_id), safe="")
        return self._request("POST", f"/v1/admin/partitions/{pid}/checkpoint", body={}, timeout=timeout)

    def partition_rebuild(self, partition_id: Any, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        pid = urllib.parse.quote(str(partition_id), safe="")
        return self._request("POST", f"/v1/admin/partitions/{pid}/rebuild", body={}, timeout=timeout)

    def config_get(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/config", timeout=timeout)

    def config_set(self, updates: Dict[str, Any], *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("PATCH", "/v1/admin/config", body=updates, timeout=timeout)

    def readonly_get(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/readonly", timeout=timeout)

    def readonly_set(self, enabled: bool, *, reason: str = "", timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/readonly",
            body={"enabled": bool(enabled), "reason": reason},
            timeout=timeout,
        )

    def audit(self, *, limit: int = 50, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/audit", params={"limit": limit}, timeout=timeout)

    def fstore_status(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request("GET", "/v1/admin/fstore/status", timeout=timeout)

    def fstore_overview(self, *, timeout: Optional[float] = None) -> Dict[str, Any]:
        """Alias for fstore_status()."""
        return self.fstore_status(timeout=timeout)

    def fstore_server_state(
        self, server_id: str, *, disabled: bool, timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/fstore/server/state",
            body={"server_id": server_id, "disabled": bool(disabled)},
            timeout=timeout,
        )

    def fstore_fserver_drain(
        self, node_id: str, *, enabled: bool, timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        return self.fstore_server_state(node_id, disabled=enabled, timeout=timeout)

    def fstore_fserver_traffic(
        self,
        node_id: str,
        *,
        bytes_per_second: int,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/fstore/server/traffic",
            body={"server_id": node_id, "bytes_per_second": int(bytes_per_second)},
            timeout=timeout,
        )

    def fstore_fmeta_drain(
        self, node_id: str, *, draining: bool, timeout: Optional[float] = None
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/fstore/fmeta/drain",
            body={"node_id": node_id, "draining": bool(draining)},
            timeout=timeout,
        )

    def fstore_recovery_pause(self, *, paused: bool, timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/fstore/recovery/pause",
            body={"paused": bool(paused)},
            timeout=timeout,
        )

    def fstore_probe(self, *, server_id: str = "", timeout: Optional[float] = None) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/admin/fstore/probe",
            body={"server_id": server_id},
            timeout=timeout,
        )

    def rotate_tenant_key(
        self,
        tenant_id: str,
        *,
        old_key_id: str,
        role: str = "",
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        tid = urllib.parse.quote(tenant_id, safe="")
        body: Dict[str, Any] = {"old_key_id": old_key_id}
        if role:
            body["role"] = role
        return self._request("POST", f"/v1/tenants/{tid}/keys/rotate", body=body, timeout=timeout)
