#!/usr/bin/env python3
"""Logical Backup & PITR Restore CLI for vecdb + FStore.

Exports all live records via paginated GET /v1/records into a gzipped JSONL
archive paired with a SHA-256 manifest, and restores into any target vecdb
cluster using idempotent POST /v1/records:batch calls with optional verification.

Usage:
  ./scripts/vecdb-backup.py export --url http://127.0.0.1:8080 --token "$TOKEN" --out /backup/snap-2026
  ./scripts/vecdb-backup.py restore --url http://127.0.0.1:8080 --token "$TOKEN" --in /backup/snap-2026 --verify
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional


def _http_json(
    method: str,
    url: str,
    token: str,
    *,
    body: Any = None,
    timeout: float = 30.0,
    tenant_id: Optional[str] = None,
    collection: Optional[str] = None,
) -> Any:
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    if tenant_id:
        headers["X-Tenant-ID"] = tenant_id
    if collection:
        headers["X-Collection"] = collection
    raw = None
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=raw, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read().decode("utf-8")
            return json.loads(data) if data else {}
    except urllib.error.HTTPError as err:
        detail = err.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} failed with HTTP {err.code}: {detail}") from err


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def cmd_export(args: argparse.Namespace) -> int:
    base = args.url.rstrip("/")
    out_prefix = Path(args.out)
    out_prefix.parent.mkdir(parents=True, exist_ok=True)
    archive_path = Path(str(out_prefix) + ".jsonl.gz")
    manifest_path = Path(str(out_prefix) + ".manifest.json")

    t0 = time.monotonic()
    cursor = ""
    total = 0
    dimension = 0
    max_revision = 0
    sample_ids: List[str] = []

    with gzip.open(archive_path, "wt", encoding="utf-8") as gz:
        while True:
            params: Dict[str, Any] = {"limit": args.page_size}
            if cursor:
                params["cursor"] = cursor
            url = f"{base}/v1/records?{urllib.parse.urlencode(params)}"
            page = _http_json(
                "GET",
                url,
                args.token,
                timeout=args.timeout,
                tenant_id=args.tenant_id,
                collection=args.collection,
            )
            records = page.get("records") or []
            for rec in records:
                if rec.get("deleted"):
                    continue
                vec = rec.get("vector") or []
                if dimension == 0 and vec:
                    dimension = len(vec)
                rev = int(rec.get("revision") or 0)
                if rev > max_revision:
                    max_revision = rev
                row = {
                    "id": rec["id"],
                    "revision": rev,
                    "vector": vec,
                    "payload": rec.get("payload") or {},
                }
                gz.write(json.dumps(row, ensure_ascii=False) + "\n")
                total += 1
                if len(sample_ids) < 5:
                    sample_ids.append(rec["id"])
            cursor = page.get("next_cursor") or ""
            if not cursor:
                break

    checksum = _sha256_file(archive_path)
    elapsed = round(time.monotonic() - t0, 3)
    manifest = {
        "format": "vecdb-pitr-jsonl-gz-v1",
        "exported_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "source_url": base,
        "tenant_id": args.tenant_id or "",
        "collection": args.collection or "",
        "record_count": total,
        "dimension": dimension,
        "max_revision": max_revision,
        "archive_file": archive_path.name,
        "archive_sha256": checksum,
        "archive_bytes": archive_path.stat().st_size,
        "sample_ids": sample_ids,
        "elapsed_seconds": elapsed,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(manifest, indent=2))
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    base = args.url.rstrip("/")
    in_prefix = Path(args.input)
    archive_path = Path(str(in_prefix) + ".jsonl.gz")
    manifest_path = Path(str(in_prefix) + ".manifest.json")

    if not archive_path.exists() or not manifest_path.exists():
        raise FileNotFoundError(f"backup files not found at prefix {in_prefix}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    actual_sha = _sha256_file(archive_path)
    expected_sha = manifest.get("archive_sha256", "")
    if expected_sha and actual_sha != expected_sha:
        raise RuntimeError(f"checksum mismatch: expected {expected_sha}, got {actual_sha}")

    t0 = time.monotonic()
    restored = 0
    batches = 0
    batch: List[Dict[str, Any]] = []
    req_prefix = f"restore-{actual_sha[:12]}"

    def flush(items: List[Dict[str, Any]]) -> None:
        nonlocal restored, batches
        if not items:
            return
        _http_json(
            "POST",
            f"{base}/v1/records:batch",
            args.token,
            body={"items": items},
            timeout=args.timeout,
            tenant_id=args.tenant_id,
            collection=args.collection,
        )
        restored += len(items)
        batches += 1

    with gzip.open(archive_path, "rt", encoding="utf-8") as gz:
        for seq, line in enumerate(gz):
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            batch.append(
                {
                    "id": row["id"],
                    "vector": row["vector"],
                    "payload": row.get("payload") or {},
                    "request_id": f"{req_prefix}-{seq}",
                }
            )
            if len(batch) >= args.batch_size:
                flush(batch)
                batch = []
    flush(batch)

    verified = 0
    if args.verify:
        for sid in manifest.get("sample_ids") or []:
            encoded = urllib.parse.quote(sid, safe="")
            got = _http_json(
                "GET",
                f"{base}/v1/records/{encoded}",
                args.token,
                timeout=args.timeout,
                tenant_id=args.tenant_id,
                collection=args.collection,
            )
            if got.get("id") != sid or got.get("deleted"):
                raise RuntimeError(f"post-restore verification failed for sample id {sid}")
            verified += 1

    summary = {
        "status": "restored",
        "archive_sha256": actual_sha,
        "restored_records": restored,
        "batches": batches,
        "verified_samples": verified,
        "elapsed_seconds": round(time.monotonic() - t0, 3),
    }
    print(json.dumps(summary, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="vecdb + FStore Backup & PITR Restore CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_exp = sub.add_parser("export", help="Export records to gzipped JSONL + SHA-256 manifest")
    p_exp.add_argument("--url", required=True)
    p_exp.add_argument("--token", required=True)
    p_exp.add_argument("--out", required=True, help="Output path prefix (creates .jsonl.gz & .manifest.json)")
    p_exp.add_argument("--page-size", type=int, default=500)
    p_exp.add_argument("--timeout", type=float, default=30.0)
    p_exp.add_argument("--tenant-id", default=None)
    p_exp.add_argument("--collection", default=None)

    p_res = sub.add_parser("restore", help="Verify SHA-256 manifest and restore via /v1/records:batch")
    p_res.add_argument("--url", required=True)
    p_res.add_argument("--token", required=True)
    p_res.add_argument("--in", dest="input", required=True, help="Input backup prefix")
    p_res.add_argument("--batch-size", type=int, default=256)
    p_res.add_argument("--timeout", type=float, default=30.0)
    p_res.add_argument("--verify", action="store_true", help="Spot-check sample IDs after restore")
    p_res.add_argument("--tenant-id", default=None)
    p_res.add_argument("--collection", default=None)

    args = parser.parse_args()
    if args.command == "export":
        return cmd_export(args)
    return cmd_restore(args)


if __name__ == "__main__":
    raise SystemExit(main())
