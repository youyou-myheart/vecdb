import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BACKUP_SCRIPT = str(Path(__file__).resolve().parent / "vecdb-backup.py")


class _BackupMockHandler(BaseHTTPRequestHandler):
    store = {}
    batches = []
    fail_verify_id = None

    def log_message(self, format, *args):
        return

    def _send(self, code, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.headers.get("Authorization") != "Bearer backup-tok":
            self._send(401, {"error": "unauthorized"})
            return
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/v1/records":
            qs = urllib.parse.parse_qs(parsed.query)
            limit = int(qs.get("limit", ["100"])[0])
            cursor = qs.get("cursor", [""])[0]
            all_ids = sorted(self.store.keys())
            start = 0
            if cursor and cursor in all_ids:
                start = all_ids.index(cursor) + 1
            page_ids = all_ids[start : start + limit]
            next_cursor = page_ids[-1] if start + limit < len(all_ids) else ""
            self._send(200, {"records": [self.store[k] for k in page_ids], "next_cursor": next_cursor})
            return
        if parsed.path.startswith("/v1/records/"):
            rec_id = urllib.parse.unquote(parsed.path.split("/v1/records/", 1)[1])
            if rec_id == self.fail_verify_id or rec_id not in self.store:
                self._send(200, {"id": rec_id, "deleted": True})
                return
            self._send(200, self.store[rec_id])
            return
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.headers.get("Authorization") != "Bearer backup-tok":
            self._send(401, {"error": "unauthorized"})
            return
        if self.path == "/v1/records:batch":
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            items = body.get("items") or []
            self.batches.append(items)
            for it in items:
                self.store[it["id"]] = {
                    "id": it["id"],
                    "revision": 1,
                    "vector": it["vector"],
                    "payload": it.get("payload") or {},
                    "deleted": False,
                }
            self._send(200, {"results": [{"durable": True} for _ in items]})
            return
        self._send(404, {"error": "not found"})


class VecDBBackupTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _BackupMockHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _BackupMockHandler.store = {
            f"rec-{i}": {
                "id": f"rec-{i}",
                "revision": i + 1,
                "vector": [float(i), 1.0, 0.0, 0.0],
                "payload": {"k": f"v{i}"},
                "deleted": False,
            }
            for i in range(5)
        }
        _BackupMockHandler.store["rec-deleted"] = {
            "id": "rec-deleted",
            "revision": 9,
            "vector": [0.0, 0.0, 0.0, 0.0],
            "payload": {},
            "deleted": True,
        }
        _BackupMockHandler.batches = []
        _BackupMockHandler.fail_verify_id = None

    def test_paginated_export_batched_restore_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            prefix = str(Path(tmp) / "snap")
            # 1) Paginated export (page-size=2 across 6 total records, 1 deleted -> 5 exported)
            out = subprocess.check_output(
                [
                    sys.executable,
                    BACKUP_SCRIPT,
                    "export",
                    "--url",
                    self.base_url,
                    "--token",
                    "backup-tok",
                    "--out",
                    prefix,
                    "--page-size",
                    "2",
                ],
                timeout=15,
            ).decode("utf-8")
            manifest = json.loads(out)
            self.assertEqual(manifest["record_count"], 5)
            self.assertEqual(manifest["dimension"], 4)
            self.assertEqual(len(manifest["archive_sha256"]), 64)

            # 2) Clear store & restore with batch-size=2 + verify
            _BackupMockHandler.store.clear()
            res_out = subprocess.check_output(
                [
                    sys.executable,
                    BACKUP_SCRIPT,
                    "restore",
                    "--url",
                    self.base_url,
                    "--token",
                    "backup-tok",
                    "--in",
                    prefix,
                    "--batch-size",
                    "2",
                    "--verify",
                ],
                timeout=15,
            ).decode("utf-8")
            summary = json.loads(res_out)
            self.assertEqual(summary["restored_records"], 5)
            self.assertEqual(summary["batches"], 3)
            self.assertEqual(summary["verified_samples"], 5)
            self.assertEqual(len(_BackupMockHandler.store), 5)

            # 3) --verify must fail if a sampled ID comes back deleted
            _BackupMockHandler.fail_verify_id = "rec-0"
            proc = subprocess.run(
                [
                    sys.executable,
                    BACKUP_SCRIPT,
                    "restore",
                    "--url",
                    self.base_url,
                    "--token",
                    "backup-tok",
                    "--in",
                    prefix,
                    "--verify",
                ],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("verification failed", proc.stderr)

            # 4) Tampering with 1 byte of archive must trigger SHA-256 mismatch error
            _BackupMockHandler.fail_verify_id = None
            archive = Path(prefix + ".jsonl.gz")
            raw = bytearray(archive.read_bytes())
            raw[-1] ^= 0xFF
            archive.write_bytes(bytes(raw))
            proc2 = subprocess.run(
                [
                    sys.executable,
                    BACKUP_SCRIPT,
                    "restore",
                    "--url",
                    self.base_url,
                    "--token",
                    "backup-tok",
                    "--in",
                    prefix,
                ],
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn("checksum mismatch", proc2.stderr)


if __name__ == "__main__":
    unittest.main()
