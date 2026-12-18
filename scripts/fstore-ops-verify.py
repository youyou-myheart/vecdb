#!/usr/bin/env python3
"""Joint 9-node FStore + vector-server-fha + vectorctl observability, control-plane,
hot-config, audit logging, and operational verification script.

Usage:
  python3 scripts/fstore-ops-verify.py FSTORE_SOURCE FSTORE_BUILD SERVER_BIN VECTORCTL_BIN
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.request

if len(sys.argv) < 5:
    print(__doc__, file=sys.stderr)
    sys.exit(2)

SOURCE = Path(sys.argv[1]).resolve()
BUILD_ARG = sys.argv[2]
SERVER_BIN = str(Path(sys.argv[3]).resolve())
VECTORCTL_BIN = str(Path(sys.argv[4]).resolve())
ROOT = Path(f"/tmp/vecdb-fstore-ops-verify-{int(time.time())}")
ROOT.mkdir(parents=True, exist_ok=False)

sys.path.insert(0, str(SOURCE / "tests/integration"))
sys.argv = [sys.argv[0], BUILD_ARG]
from fmaster import BUILD, Process, endpoint


def http_req(url, token="", method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, resp.read().decode()


def main():
    addresses = [endpoint() for _ in range(9)]
    admin_addrs = [endpoint() for _ in range(9)]
    fstore_admin_token = "fstore-admin-secret-token-1234"
    api_token = "vecdb-ops-verify-secret-token-1234"

    servers, metas = [], []
    lines = ['cluster_id: "vecdb-ops-verify"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = ROOT / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([
            BUILD / "chunk_server", disk, addresses[i],
            f"--server-id=s{i}",
            f"--admin-listen={admin_addrs[i]}",
            f"--admin-token={fstore_admin_token}",
        ], addresses[i], ROOT / f"server-{i}.log"))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6+i]}" }}')
        metas.append(Process([
            BUILD / "fmeta",
            f"--data-dir={ROOT / f'meta-{i}'}",
            f"--listen={addresses[6+i]}",
            f"--node-id=m{i}",
            "--cluster-id=vecdb-ops-verify",
            "--config-timeout-ms=10000",
            f"--admin-listen={admin_addrs[6+i]}",
            f"--admin-token={fstore_admin_token}",
        ], addresses[6+i], ROOT / f"meta-{i}.log"))
    lines += ['metadata { routing_version: 2 capacity: 4194304', *(f'voter_endpoints: "{a}"' for a in addresses[:5]), '}']
    topology = ROOT / "topology.pbtxt"
    topology.write_text("\n".join(lines))
    fha = ROOT / "master.pbtxt"
    fha.write_text("\n".join([
        'node_id: "master"', 'bucket_count: 1', 'capacity: 4194304',
        'rpc_timeout_ms: 100', 'heartbeat_interval_ms: 100', 'election_timeout_ms: 1000',
        *(f'meta_endpoints: "{a}"' for a in addresses[:5]),
        'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
    ]))
    master = Process([
        BUILD / "fmaster", f"--data-dir={ROOT / 'master'}", f"--listen={addresses[5]}",
        f"--admin-listen={admin_addrs[5]}", f"--admin-token={fstore_admin_token}",
        f"--config={topology}", f"--fha-config={fha}",
        "--heartbeat-interval-ms=100", "--heartbeat-timeout-ms=3000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000",
    ], addresses[5], ROOT / "master.log")

    def call(tool, address, *args):
        r = subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=15)
        assert r.returncode == 0, (tool, args, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def state():
        return call("fmaster_cli", addresses[5], "list")

    def eventually(fn, reason, timeout=30):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            v = fn()
            if v:
                return v
            time.sleep(0.1)
        raise AssertionError((reason, state()))

    def leaders():
        v = state()
        found = {}
        for m in v["fmetas"]:
            if m["ready"] and m["online"]:
                for s in m["shards"]:
                    if s["leader"] and not s["error"]:
                        found[s["shard_id"]] = int(m["node_id"][1:])
        return found

    srv_proc = None
    try:
        for p in servers + metas + [master]:
            p.start()
        call("fha_cli", addresses[5], "bootstrap", 0)
        call("fha_cli", addresses[5], "campaign", 0)
        eventually(lambda: all(s["online"] for s in state()["servers"]), "FServers online")
        call("fmaster_cli", addresses[5], "space-create", "vecdata", 3, 4194304, "--placement=single-dc", "--initial-pgs=17")
        pool = call("fmaster_cli", addresses[5], "pool-create", "vecdb", "vecdata", "--shards=2")["pool"]
        expected = set(pool["shard_ids"])
        eventually(lambda: set(leaders()) == expected, "FMeta leaders")
        print("PASS 1/5: 9-node FStore cluster online with admin HTTP endpoints", flush=True)

        # Verify direct FStore admin endpoints on fmaster, fmeta, and chunk_server.
        code, body = http_req(f"http://{admin_addrs[5]}/readyz", fstore_admin_token)
        assert code == 200 and '"ready":true' in body, (code, body)
        code, metrics = http_req(f"http://{admin_addrs[5]}/metrics", fstore_admin_token)
        assert code == 200 and "fstore_fmaster_servers_online 5" in metrics, metrics
        code, meta_metrics = http_req(f"http://{admin_addrs[6]}/metrics", fstore_admin_token)
        assert code == 200 and "fstore_fmeta_ready 1" in meta_metrics, meta_metrics
        code, meta_status = http_req(f"http://{admin_addrs[6]}/v1/status", fstore_admin_token)
        assert code == 200 and '"fha_election_timeout_ms":2500' in meta_status and '"fha_rpc_timeout_ms":200' in meta_status, meta_status
        code, srv_metrics = http_req(f"http://{admin_addrs[0]}/metrics", fstore_admin_token)
        assert code == 200 and "fstore_fserver_traffic_rate_bytes_per_second" in srv_metrics, srv_metrics
        assert 'fstore_fserver_traffic_granted_bytes_total{lane="meta_express"}' in srv_metrics, srv_metrics
        assert "fstore_fserver_metaspace_writes_total" in srv_metrics, srv_metrics
        code, srv_status = http_req(f"http://{admin_addrs[0]}/v1/status", fstore_admin_token)
        assert code == 200 and '"metaspace_qos":{' in srv_status, srv_status
        code, local_tr = http_req(f"http://{admin_addrs[0]}/v1/ops/traffic", fstore_admin_token, "POST", {"bytes_per_second": 536870912})
        assert code == 200 and "536870912" in local_tr, (code, local_tr)
        print("PASS 2/5: Direct FStore fmaster/fmeta/chunk_server /readyz, /metrics, /v1/ops/traffic", flush=True)

        # Boot vector-server-fha wired to FSTORE_MASTER_ADMIN & AUDIT_LOG_FILE.
        http_addr = endpoint()
        grpc_addr = endpoint()
        journal_addr = endpoint()
        audit_file = ROOT / "vecdb-audit.jsonl"
        srv_env = dict(
            os.environ,
            STORAGE_BACKEND="fstore",
            FSTORE_MASTER=addresses[5],
            FSTORE_MASTER_ADMIN=f"http://{admin_addrs[5]}",
            FSTORE_ADMIN_TOKEN=fstore_admin_token,
            FSTORE_POOL="vecdb",
            FSTORE_BUCKET="vecdb-ops-objects",
            FSTORE_WRITE_BLOCK_BYTES="4194304",
            FSTORE_PARTITION_DOMAINS="true",
            VECDB_MUTATION_GROUP_RECORDS="256",
            FSTORE_FHA_VOTERS=",".join(addresses[:5]),
            FSTORE_FHA_BOOTSTRAP="true",
            FSTORE_JOURNAL_LISTEN=journal_addr,
            FSTORE_JOURNAL_ADVERTISE=journal_addr,
            DATA_BACKEND="txn",
            NAMESPACE="ops-verify",
            DIMENSION="4",
            PARTITIONS="4",
            LISTEN_ADDR=http_addr,
            GRPC_LISTEN_ADDR=grpc_addr,
            API_TOKEN=api_token,
            AUDIT_LOG_FILE=str(audit_file),
        )
        srv_log = ROOT / "vector-server.log"
        with srv_log.open("w") as log:
            srv_proc = subprocess.Popen([SERVER_BIN], env=srv_env, stdout=log, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 60
            while True:
                try:
                    c, _ = http_req(f"http://{http_addr}/healthz", api_token)
                    if c == 200:
                        break
                except Exception:
                    if srv_proc.poll() is not None or time.monotonic() > deadline:
                        print(srv_log.read_text()[-2500:], flush=True)
                        raise
                    time.sleep(0.1)

            def ctl(*cargs, expect_ok=True, parse_json=True):
                env = dict(os.environ, API_TOKEN=api_token, VECTOR_ENDPOINT=f"http://{http_addr}")
                r = subprocess.run([VECTORCTL_BIN, *cargs], env=env, capture_output=True, text=True, timeout=30)
                if expect_ok:
                    assert r.returncode == 0, (cargs, r.stdout, r.stderr)
                else:
                    assert r.returncode != 0, (cargs, r.stdout, r.stderr)
                    return r.stderr
                return json.loads(r.stdout) if parse_json else r.stdout

            # Write records across partitions & inspect vecdb ops endpoints.
            for i in range(16):
                ctl("record", "upsert", "--id", f"v{i}", "--vector", f"[{i},1,2,3]", "--request-id", f"req-{i}")
            ctl("ops", "partition", "sync", "--id", "0")
            ctl("ops", "partition", "checkpoint", "--id", "0")
            parts = ctl("ops", "partitions")
            assert len(parts["partitions"]) == 4, parts
            assert len(parts["blobstate_domains"]) >= 4, parts

            ov = ctl("ops", "overview")
            assert ov["partitions_summary"]["count"] == 4, ov
            assert ov["fstore"]["summary"]["servers_online"] == 5, ov
            assert ov["fstore"]["summary"]["fmetas_ready"] == 3, ov

            prom = ctl("ops", "metrics", parse_json=False)
            assert "vecdb_partition_wal_lag" in prom and "vecdb_blobstate_appends_total" in prom, prom
            print("PASS 3/5: vectorctl ops overview, partitions, sync/checkpoint, Prometheus /metrics", flush=True)

            # Hot-config & Read-Only maintenance mode verification.
            cfg = ctl("ops", "config", "set", "--default-ef-search", "96", "--slow-query-ms", "15",
                      "--mutation-group-records", "128", "--sync-interval-ms", "250")
            assert cfg["default_ef_search"] == 96 and cfg["mutation_group_records"] == 128 and cfg["sync_interval_ms"] == 250, cfg
            ctl("ops", "readonly", "enable", "--reason", "planned-maintenance")
            err_msg = ctl("record", "upsert", "--id", "ro-blocked", "--vector", "[1,2,3,4]", "--request-id", "ro-1", expect_ok=False)
            assert "read-only" in err_msg, err_msg
            # Reads still work while read-only.
            got = ctl("record", "get", "--id", "v0")
            assert got["id"] == "v0", got
            ctl("ops", "readonly", "disable")
            ctl("record", "upsert", "--id", "ro-after", "--vector", "[1,2,3,4]", "--request-id", "ro-2")
            print("PASS 4/5: Runtime hot-config & Read-Only maintenance mode enforcement", flush=True)

            # Joint FStore control-plane ops via vectorctl (proxied + audited).
            fs_st = ctl("fstore", "status")
            assert fs_st["summary"]["servers_online"] == 5 and fs_st["writable"] is True, fs_st
            tr = ctl("fstore", "server", "traffic", "--id", "s0", "--bytes-per-sec", "536870912")
            assert tr["ok"] is True and tr["bytes_per_second"] == 536870912, tr
            dr = ctl("fstore", "server", "drain", "--id", "s4")
            assert dr["ok"] is True and dr["disabled"] is True, dr
            ud = ctl("fstore", "server", "undrain", "--id", "s4")
            assert ud["ok"] is True and ud["disabled"] is False, ud
            md = ctl("fstore", "fmeta", "drain", "--id", "m2")
            assert md["ok"] is True and md["draining"] is True, md
            mu = ctl("fstore", "fmeta", "undrain", "--id", "m2")
            assert mu["ok"] is True and mu["draining"] is False, mu
            rp = ctl("fstore", "recovery", "pause")
            assert rp["ok"] is True and rp["paused"] is True, rp
            rr = ctl("fstore", "recovery", "resume")
            assert rr["ok"] is True and rr["paused"] is False, rr
            pr = ctl("fstore", "probe")
            assert pr["ok"] is True and pr["scheduled_servers"] >= 5, pr

            # Verify structured audit logs on BOTH vecdb and FStore fmaster.
            audit_res = ctl("ops", "audit", "--limit", "50")
            actions = {e["action"] for e in audit_res["entries"]}
            for req_act in ("partition_sync", "partition_checkpoint", "runtime_config_update",
                            "set_read_only", "fstore_server_traffic", "fstore_server_state",
                            "fstore_fmeta_drain", "fstore_recovery_pause", "fstore_probe"):
                assert req_act in actions, (req_act, actions)
            assert audit_file.exists() and len(audit_file.read_text().strip().splitlines()) >= 9
            code, fs_audit_raw = http_req(f"http://{admin_addrs[5]}/v1/audit?limit=50", fstore_admin_token)
            fs_audit = json.loads(fs_audit_raw)
            assert code == 200 and fs_audit["total"] >= 8, fs_audit
            print(f"PASS 5/5: Joint FStore ops + dual audit logs verified (vecdb={audit_res['count']} entries, fmaster={fs_audit['total']} entries)", flush=True)
    finally:
        if srv_proc is not None:
            srv_proc.kill()
            srv_proc.wait(timeout=10)
        for p in reversed(servers + metas + [master]):
            p.stop()
        shutil.rmtree(ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
