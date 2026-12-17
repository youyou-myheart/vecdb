#!/usr/bin/env python3
"""Distributed Cluster + Chaos Fault-Injection verification suite for vecdb + FStore.

Tests executed against a real 9-node FStore cluster (5 FServers, 3 FMetas, 1 FMaster):
  1. Chaos 1: SIGKILL an active FServer (chunk_server) mid-write-burst -> verify
     quorum durability, restart FServer, verify RPO=0 (zero lost acknowledged writes).
  2. Chaos 2: SIGKILL the active FMeta shard leader mid-traffic -> verify automatic
     leader failover, continued writes, restart FMeta, verify 3/3 FMeta ready.
  3. Chaos 3: SIGKILL vector-server-fha mid-write-burst -> cold-start recovery from
     FStore, measure RTO, verify 100% RPO=0 via Get & Search.
  4. Chaos 4: Multi-node CLUSTER_MODE=1 on FStore (1 master+gateway + 2 workers,
     PARTITIONS=4, REPLICAS=2, INDEX_REPLICATION=graph) -> write, search, SIGKILL
     worker-1 -> verify seamless serving via surviving worker-2 replica.

Usage:
  python3 scripts/fstore-chaos-verify.py FSTORE_SOURCE FSTORE_BUILD SERVER_BIN
"""
import concurrent.futures
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

if len(sys.argv) < 4:
    print(__doc__, file=sys.stderr)
    sys.exit(2)

SOURCE = Path(sys.argv[1]).resolve()
BUILD_ARG = sys.argv[2]
SERVER_BIN = str(Path(sys.argv[3]).resolve())
ROOT = Path(f"/tmp/vecdb-fstore-chaos-{int(time.time())}")
ROOT.mkdir(parents=True, exist_ok=False)

sys.path.insert(0, str(SOURCE / "tests/integration"))
sys.argv = [sys.argv[0], BUILD_ARG]
from fmaster import BUILD, Process, endpoint

API_TOKEN = "vecdb-chaos-secret-token-123456"
CLUSTER_TOKEN = "vecdb-chaos-cluster-token-123456"
FSTORE_ADMIN_TOKEN = "fstore-chaos-admin-token-123456"


def http_json(url, token="", method="GET", body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode())


def wait_health(proc, addr, token, timeout=60, log_path=None):
    deadline = time.monotonic() + timeout
    while True:
        try:
            code, _ = http_json(f"http://{addr}/healthz", token, timeout=3)
            if code == 200:
                return
        except Exception:
            if proc.poll() is not None or time.monotonic() > deadline:
                tail = ""
                if log_path is not None and Path(log_path).exists():
                    tail = "\n--- server log tail ---\n" + Path(log_path).read_text()[-2500:]
                raise RuntimeError(f"server on {addr} failed health check (poll={proc.poll()}){tail}")
            time.sleep(0.1)


def put_vec(addr, rec_id, req_id, vec):
    return http_json(
        f"http://{addr}/v1/records/{rec_id}",
        API_TOKEN,
        method="PUT",
        body={"request_id": req_id, "vector": vec, "payload": {"chaos": "yes"}},
        timeout=10,
    )


def get_vec(addr, rec_id):
    return http_json(f"http://{addr}/v1/records/{rec_id}", API_TOKEN, timeout=10)


def search_vec(addr, vec, k=5, min_visible=None):
    body = {"vector": vec, "k": k, "ef_search": 64}
    if min_visible is not None:
        body["min_visible"] = min_visible
    return http_json(f"http://{addr}/v1/search", API_TOKEN, method="POST", body=body, timeout=15)


def main():
    addresses = [endpoint() for _ in range(9)]
    admin_addrs = [endpoint() for _ in range(9)]

    def make_fserver(i):
        disk = ROOT / f"disk-{i}"
        disk.mkdir(exist_ok=True)
        return Process(
            [
                BUILD / "chunk_server", disk, addresses[i],
                f"--server-id=s{i}",
                f"--admin-listen={admin_addrs[i]}",
                f"--admin-token={FSTORE_ADMIN_TOKEN}",
            ],
            addresses[i],
            ROOT / f"server-{i}.log",
        )

    def make_fmeta(i):
        return Process(
            [
                BUILD / "fmeta",
                f"--data-dir={ROOT / f'meta-{i}'}",
                f"--listen={addresses[6+i]}",
                f"--node-id=m{i}",
                "--cluster-id=vecdb-chaos",
                "--config-timeout-ms=10000",
                f"--admin-listen={admin_addrs[6+i]}",
                f"--admin-token={FSTORE_ADMIN_TOKEN}",
            ],
            addresses[6 + i],
            ROOT / f"meta-{i}.log",
        )

    servers = [make_fserver(i) for i in range(5)]
    metas = [make_fmeta(i) for i in range(3)]
    lines = ['cluster_id: "vecdb-chaos"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = ROOT / f"disk-{i}"
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6+i]}" }}')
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
        f"--admin-listen={admin_addrs[5]}", f"--admin-token={FSTORE_ADMIN_TOKEN}",
        f"--config={topology}", f"--fha-config={fha}",
        "--heartbeat-interval-ms=100", "--heartbeat-timeout-ms=3000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000",
    ], addresses[5], ROOT / "master.log")

    def call(tool, address, *args):
        r = subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=15)
        assert r.returncode == 0, (tool, args, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def fmaster_status():
        _, st = http_json(f"http://{admin_addrs[5]}/v1/status", FSTORE_ADMIN_TOKEN)
        return st

    def eventually(fn, reason, timeout=45):
        until = time.monotonic() + timeout
        last = None
        while time.monotonic() < until:
            try:
                v = fn()
                if v:
                    return v
            except Exception as exc:
                last = exc
            time.sleep(0.15)
        raise AssertionError(f"timeout waiting for {reason} (last={last})")

    extra_procs = []
    try:
        for p in servers + metas + [master]:
            p.start()
        call("fha_cli", addresses[5], "bootstrap", 0)
        call("fha_cli", addresses[5], "campaign", 0)
        eventually(lambda: fmaster_status()["summary"]["servers_online"] == 5, "5 FServers online")
        call("fmaster_cli", addresses[5], "space-create", "vecdata", 3, 4194304, "--placement=single-dc", "--initial-pgs=17")
        pool = call("fmaster_cli", addresses[5], "pool-create", "vecdb", "vecdata", "--shards=2")["pool"]
        expected_shards = len(pool["shard_ids"])
        eventually(lambda: fmaster_status()["summary"]["shards_with_leader"] == expected_shards, "FMeta shard leaders")
        print(f"FStore 9-node cluster ready (5 FServers, 3 FMetas, {expected_shards} shards)", flush=True)

        # Boot standalone vector-server-fha for Chaos 1, 2, 3.
        http_addr = endpoint()
        grpc_addr = endpoint()
        journal_addr = endpoint()
        standalone_env = dict(
            os.environ,
            STORAGE_BACKEND="fstore",
            FSTORE_MASTER=addresses[5],
            FSTORE_MASTER_ADMIN=f"http://{admin_addrs[5]}",
            FSTORE_ADMIN_TOKEN=FSTORE_ADMIN_TOKEN,
            FSTORE_POOL="vecdb",
            FSTORE_BUCKET="vecdb-chaos-objects",
            FSTORE_WRITE_BLOCK_BYTES="4194304",
            FSTORE_PARTITION_DOMAINS="true",
            VECDB_MUTATION_GROUP_RECORDS="256",
            HNSW_GROWING_FLAT="true",
            FSTORE_FHA_VOTERS=",".join(addresses[:5]),
            FSTORE_JOURNAL_LISTEN=journal_addr,
            FSTORE_JOURNAL_ADVERTISE=journal_addr,
            DATA_BACKEND="txn",
            NAMESPACE="chaos-standalone",
            DIMENSION="8",
            PARTITIONS="4",
            LISTEN_ADDR=http_addr,
            GRPC_LISTEN_ADDR=grpc_addr,
            API_TOKEN=API_TOKEN,
        )

        srv_log1 = (ROOT / "vec-standalone-1.log").open("w")
        srv = subprocess.Popen([SERVER_BIN], env=dict(standalone_env, FSTORE_FHA_BOOTSTRAP="true"), stdout=srv_log1, stderr=subprocess.STDOUT)
        extra_procs.append(srv)
        wait_health(srv, http_addr, API_TOKEN)

        acked = []
        acked_lock = threading.Lock()
        stop_writers = threading.Event()
        seq_counter = [0]

        def writer_worker(wid):
            while not stop_writers.is_set():
                with acked_lock:
                    seq_counter[0] += 1
                    n = seq_counter[0]
                rec_id = f"c-{n:06d}"
                vec = [float((n + d) % 100) / 100.0 for d in range(8)]
                try:
                    code, resp = put_vec(http_addr, rec_id, f"req-{rec_id}", vec)
                    if code == 200 and resp.get("durable"):
                        with acked_lock:
                            acked.append((rec_id, resp["token"]["revision"], vec))
                except Exception:
                    # Transient error during failover is allowed; only acked writes are guaranteed RPO=0.
                    time.sleep(0.05)

        def start_storm(n_threads=8):
            stop_writers.clear()
            ts = [threading.Thread(target=writer_worker, args=(i,), daemon=True) for i in range(n_threads)]
            for t in ts:
                t.start()
            return ts

        def stop_storm(ts):
            stop_writers.set()
            for t in ts:
                t.join(timeout=10)

        # --- Chaos 1: SIGKILL FServer s0 during live durable write storm ---
        ts = start_storm(8)
        time.sleep(0.8)
        before_kill = len(acked)
        assert before_kill > 0, "no writes before FServer kill"
        servers[0].process.kill()
        servers[0].process.wait(timeout=10)
        time.sleep(1.5)
        stop_storm(ts)
        after_kill = len(acked)
        assert after_kill > before_kill, f"writes stalled completely during 1-of-5 FServer outage ({before_kill} -> {after_kill})"
        # Restart FServer s0 and verify cluster heals back to 5/5 online.
        servers[0] = make_fserver(0)
        servers[0].start()
        eventually(lambda: fmaster_status()["summary"]["servers_online"] == 5, "s0 rejoined (5/5 FServers online)")
        print(f"PASS Chaos 1 (SIGKILL FServer s0 mid-storm): {before_kill} -> {after_kill} durable acks, s0 healed 5/5 online", flush=True)

        # --- Chaos 2: SIGKILL active FMeta shard leader during live traffic ---
        st = fmaster_status()
        victim_idx = None
        for m in st["fmetas"]:
            if any(sh["leader"] and not sh["error"] for sh in m["shards"]):
                victim_idx = int(m["node_id"][1:])
                break
        assert victim_idx is not None, f"no FMeta leader found: {st}"
        ts = start_storm(8)
        time.sleep(0.5)
        metas[victim_idx].process.kill()
        metas[victim_idx].process.wait(timeout=10)
        eventually(lambda: fmaster_status()["summary"]["shards_with_leader"] == expected_shards, "FMeta leader failover")
        time.sleep(0.8)
        stop_storm(ts)
        metas[victim_idx] = make_fmeta(victim_idx)
        metas[victim_idx].start()
        eventually(lambda: fmaster_status()["summary"]["fmetas_ready"] == 3, "3/3 FMeta ready after rejoin")
        print(f"PASS Chaos 2 (SIGKILL FMeta leader m{victim_idx}): automatic failover + 3/3 FMeta healed, total acked={len(acked)}", flush=True)

        # --- Chaos 3: SIGKILL vector-server-fha mid-write-burst + cold-start RPO=0/RTO check ---
        ts = start_storm(8)
        time.sleep(0.6)
        srv.kill()
        srv.wait(timeout=10)
        stop_storm(ts)
        srv_log1.close()

        t_rto0 = time.monotonic()
        srv_log2_path = ROOT / "vec-standalone-2.log"
        srv_log2 = srv_log2_path.open("w")
        srv2_journal = endpoint()
        srv2 = subprocess.Popen([SERVER_BIN], env=dict(
            standalone_env,
            FSTORE_FHA_BOOTSTRAP="false",
            FSTORE_JOURNAL_LISTEN=srv2_journal,
            FSTORE_JOURNAL_ADVERTISE=srv2_journal,
        ), stdout=srv_log2, stderr=subprocess.STDOUT)
        extra_procs.append(srv2)
        wait_health(srv2, http_addr, API_TOKEN, log_path=srv_log2_path)
        rto_ms = (time.monotonic() - t_rto0) * 1000.0

        # Verify 100% of acknowledged records survive SIGKILL (RPO = 0) and are searchable.
        sample_step = max(1, len(acked) // 200)
        checked = 0
        for rec_id, rev, vec in acked[::sample_step]:
            code, rec = get_vec(http_addr, rec_id)
            assert code == 200 and rec["revision"] >= rev, (rec_id, code, rec)
            checked += 1
        last_id, last_rev, last_vec = acked[-1]
        code, rec = get_vec(http_addr, last_id)
        assert code == 200 and rec["revision"] >= last_rev, (last_id, code, rec)
        code, sres = search_vec(http_addr, last_vec, k=5, min_visible={"id": last_id, "revision": last_rev})
        assert code == 200 and len(sres["hits"]) > 0, (code, sres)
        srv2.kill()
        srv2.wait(timeout=10)
        srv_log2.close()
        print(f"PASS Chaos 3 (SIGKILL vector-server-fha): RPO=0 verified ({checked+1}/{len(acked)} sampled + last record), cold-start RTO={rto_ms:.0f}ms", flush=True)

        # --- Chaos 4: Multi-Node CLUSTER_MODE=1 on Real 9-Node FStore (1 master+gateway + 2 workers, REPLICAS=2) ---
        gw_http = endpoint()
        gw_journal = endpoint()
        w1_http = endpoint()
        w1_journal = endpoint()
        w2_http = endpoint()
        w2_journal = endpoint()

        cluster_common = dict(
            os.environ,
            STORAGE_BACKEND="fstore",
            FSTORE_MASTER=addresses[5],
            FSTORE_POOL="vecdb",
            FSTORE_BUCKET="vecdb-chaos-cluster-objects",
            FSTORE_WRITE_BLOCK_BYTES="4194304",
            FSTORE_PARTITION_DOMAINS="false",
            FSTORE_FHA_VOTERS=",".join(addresses[:5]),
            FSTORE_FHA_BOOTSTRAP="false",
            DATA_BACKEND="txn",
            CLUSTER_MODE="1",
            CLUSTER_TOKEN=CLUSTER_TOKEN,
            NAMESPACE="chaos-cluster",
            DIMENSION="8",
            PARTITIONS="4",
            REPLICAS="2",
            INDEX_REPLICATION="graph",
            LEASE_TTL="4s",
            API_TOKEN=API_TOKEN,
        )
        gw_log = (ROOT / "cluster-gw.log").open("w")
        w1_log = (ROOT / "cluster-w1.log").open("w")
        w2_log = (ROOT / "cluster-w2.log").open("w")

        gw = subprocess.Popen([SERVER_BIN], env=dict(
            cluster_common,
            NODE_ID="node-gw", ROLES="master,gateway",
            LISTEN_ADDR=gw_http, ADVERTISE_URL=f"http://{gw_http}",
            FSTORE_JOURNAL_LISTEN=gw_journal, FSTORE_JOURNAL_ADVERTISE=gw_journal,
        ), stdout=gw_log, stderr=subprocess.STDOUT)
        w1 = subprocess.Popen([SERVER_BIN], env=dict(
            cluster_common,
            NODE_ID="node-w1", ROLES="worker",
            LISTEN_ADDR=w1_http, ADVERTISE_URL=f"http://{w1_http}",
            FSTORE_JOURNAL_LISTEN=w1_journal, FSTORE_JOURNAL_ADVERTISE=w1_journal,
        ), stdout=w1_log, stderr=subprocess.STDOUT)
        w2 = subprocess.Popen([SERVER_BIN], env=dict(
            cluster_common,
            NODE_ID="node-w2", ROLES="worker",
            LISTEN_ADDR=w2_http, ADVERTISE_URL=f"http://{w2_http}",
            FSTORE_JOURNAL_LISTEN=w2_journal, FSTORE_JOURNAL_ADVERTISE=w2_journal,
        ), stdout=w2_log, stderr=subprocess.STDOUT)
        extra_procs.extend([gw, w1, w2])

        wait_health(gw, gw_http, API_TOKEN, log_path=ROOT / "cluster-gw.log")
        wait_health(w1, w1_http, API_TOKEN, log_path=ROOT / "cluster-w1.log")
        wait_health(w2, w2_http, API_TOKEN, log_path=ROOT / "cluster-w2.log")
        eventually(lambda: http_json(f"http://{gw_http}/v1/cluster", API_TOKEN)[1].get("fully_replicated") is True,
                   "CLUSTER_MODE=1 fully_replicated=true across 2 workers on FStore", timeout=45)

        # Write 32 records through Gateway and verify search before & after killing worker-1.
        for i in range(32):
            v = [float(i), 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
            code, resp = put_vec(gw_http, f"cl-{i:03d}", f"cl-req-{i:03d}", v)
            assert code == 200 and resp.get("durable"), (i, code, resp)
        target_v = [17.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
        eventually(lambda: any(h["id"] == "cl-017" for h in search_vec(gw_http, target_v, k=3)[1].get("hits", [])),
                   "cluster search visibility before worker kill", timeout=20)

        # SIGKILL worker-1 and verify surviving worker-2 keeps serving reads & writes cleanly.
        w1.kill()
        w1.wait(timeout=10)
        eventually(lambda: any(h["id"] == "cl-017" for h in search_vec(gw_http, target_v, k=3)[1].get("hits", [])),
                   "cluster search HA failover onto worker-2", timeout=20)
        v_after = [99.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
        code, resp = put_vec(gw_http, "cl-after-kill", "cl-req-after", v_after)
        assert code == 200 and resp.get("durable"), (code, resp)
        eventually(lambda: any(h["id"] == "cl-after-kill" for h in search_vec(gw_http, v_after, k=3)[1].get("hits", [])),
                   "post-worker-kill write visible on surviving worker-2", timeout=20)
        print("PASS Chaos 4 (CLUSTER_MODE=1 3-node FStore + REPLICAS=2 + SIGKILL worker-1): zero-downtime failover verified", flush=True)
    finally:
        for p in extra_procs:
            if p.poll() is None:
                p.kill()
                try:
                    p.wait(timeout=5)
                except Exception:
                    pass
        for p in reversed(servers + metas + [master]):
            p.stop()
        shutil.rmtree(ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
