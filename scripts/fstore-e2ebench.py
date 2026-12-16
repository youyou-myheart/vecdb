#!/usr/bin/env python3
"""End-to-end 40k QPS benchmark of vecdb (vector-server -tags='fstore fha') backed by
a real 9-node FStore cluster (5 FServers, 3 FMetas, 1 FMaster).

Usage:
  python3 scripts/fstore-e2ebench.py FSTORE_SOURCE FSTORE_BUILD SERVER_BIN BENCH_BIN [ARTIFACT_DIR]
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
BENCH_BIN = str(Path(sys.argv[4]).resolve())
KEEP_ROOT = len(sys.argv) >= 6
ROOT = Path(sys.argv[5]).resolve() if KEEP_ROOT else Path(f"/tmp/vecdb-fstore-bench-{int(time.time())}")
ROOT.mkdir(parents=True, exist_ok=False)

RECORDS = os.environ.get("BENCH_RECORDS", "10000")
DIM = os.environ.get("BENCH_DIM", "128")
EF = os.environ.get("BENCH_EF", "64")
QPS = os.environ.get("BENCH_QPS", "40000")
DURATION = os.environ.get("BENCH_DURATION", "3s")
WORKERS = os.environ.get("BENCH_WORKERS", "128")
CLIENTS = os.environ.get("BENCH_CLIENTS", "8")
QUANT = os.environ.get("BENCH_QUANT", "f32")
PARTITIONS = os.environ.get("BENCH_PARTITIONS", "1")
WRITE_BLOCK_BYTES = os.environ.get("BENCH_WRITE_BLOCK_BYTES", "4194304")
PARTITION_DOMAINS = os.environ.get("BENCH_PARTITION_DOMAINS", "true" if int(PARTITIONS) > 1 else "false")
GROUP_RECORDS = os.environ.get("BENCH_GROUP_RECORDS", "256")
GROUP_BYTES = os.environ.get("BENCH_GROUP_BYTES", "8388608")
WRITE_WORKERS = os.environ.get("BENCH_WRITE_WORKERS", "256")
WRITE_BATCH_WORKERS = os.environ.get("BENCH_WRITE_BATCH_WORKERS", "24")
WRITE_BATCH_SIZE = os.environ.get("BENCH_WRITE_BATCH_SIZE", "128")
WRITE_ONLY = os.environ.get("BENCH_WRITE_ONLY", "false")

sys.path.insert(0, str(SOURCE / "tests/integration"))
sys.argv = [sys.argv[0], BUILD_ARG]
from fmaster import BUILD, Process, endpoint


def main():
    addresses = [endpoint() for _ in range(9)]
    servers, metas = [], []
    lines = ['cluster_id: "vecdb-e2ebench"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = ROOT / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}"], addresses[i], ROOT / f"server-{i}.log"))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6+i]}" }}')
        metas.append(Process([BUILD / "fmeta", f"--data-dir={ROOT / f'meta-{i}'}", f"--listen={addresses[6+i]}", f"--node-id=m{i}", "--cluster-id=vecdb-e2ebench", "--config-timeout-ms=10000"], addresses[6+i], ROOT / f"meta-{i}.log"))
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

    def wait_health(proc, addr, token):
        deadline = time.monotonic() + 60
        while True:
            try:
                req = urllib.request.Request(f"http://{addr}/healthz", headers={"Authorization": f"Bearer {token}"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    if resp.status == 200:
                        return
            except Exception:
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise
                time.sleep(0.1)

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
        print(f"FStore 9-node cluster ready: master={addresses[5]} pool=vecdb shards={sorted(expected)}", flush=True)

        http_addr = endpoint()
        grpc_addr = endpoint()
        journal_addr = endpoint()
        token = "vecdb-fstore-e2ebench-secret-token"
        base_env = dict(
            os.environ,
            STORAGE_BACKEND="fstore",
            FSTORE_MASTER=addresses[5],
            FSTORE_POOL="vecdb",
            FSTORE_BUCKET="vecdb-e2ebench-objects",
            FSTORE_WRITE_BLOCK_BYTES=WRITE_BLOCK_BYTES,
            FSTORE_PARTITION_DOMAINS=PARTITION_DOMAINS,
            VECDB_MUTATION_GROUP_RECORDS=GROUP_RECORDS,
            VECDB_MUTATION_GROUP_BYTES=GROUP_BYTES,
            FSTORE_FHA_VOTERS=",".join(addresses[:5]),
            FSTORE_JOURNAL_LISTEN=journal_addr,
            FSTORE_JOURNAL_ADVERTISE=journal_addr,
            DATA_BACKEND="txn",
            NAMESPACE="e2ebench",
            DIMENSION=DIM,
            PARTITIONS=PARTITIONS,
            HNSW_QUANTIZATION=QUANT,
            HNSW_EXACT_THRESHOLD="64",
            LISTEN_ADDR=http_addr,
            GRPC_LISTEN_ADDR=grpc_addr,
            API_TOKEN=token,
        )

        # 1. Start vector-server (FHA bootstrap) and execute vecdb/scripts/e2ebench -mode=remote
        with (ROOT / "vector-server-1.log").open("w") as log:
            srv_proc = subprocess.Popen([SERVER_BIN], env=dict(base_env, FSTORE_FHA_BOOTSTRAP="true"), stdout=log, stderr=subprocess.STDOUT)
            wait_health(srv_proc, http_addr, token)
            print(f"vector-server (STORAGE_BACKEND=fstore, FHA) ready: http={http_addr} grpc={grpc_addr}", flush=True)
            res = subprocess.run([
                BENCH_BIN,
                "-mode=remote",
                f"-grpc-addr={grpc_addr}",
                f"-http-addr={http_addr}",
                f"-token={token}",
                f"-records={RECORDS}",
                f"-dim={DIM}",
                f"-ef={EF}",
                f"-qps={QPS}",
                f"-duration={DURATION}",
                f"-workers={WORKERS}",
                f"-clients={CLIENTS}",
                f"-quant={QUANT}",
                f"-write-workers={WRITE_WORKERS}",
                f"-write-batch-workers={WRITE_BATCH_WORKERS}",
                f"-write-batch-size={WRITE_BATCH_SIZE}",
                f"-write-only={WRITE_ONLY}",
            ], check=False)
            if res.returncode != 0:
                print("=== vector-server-1.log tail ===", flush=True)
                print((ROOT / "vector-server-1.log").read_text()[-2500:], flush=True)
                sys.exit(res.returncode)
            srv_proc.kill()
            srv_proc.wait(timeout=10)
            srv_proc = None

        # 2. SIGKILL crash & cold-start recovery verification against the same 9-node FStore cluster
        t0 = time.monotonic()
        with (ROOT / "vector-server-2.log").open("w") as log:
            srv_proc = subprocess.Popen([SERVER_BIN], env=dict(base_env, FSTORE_FHA_BOOTSTRAP="false"), stdout=log, stderr=subprocess.STDOUT)
            wait_health(srv_proc, http_addr, token)
            print(f"vector-server cold-start recovery from FStore ready in {(time.monotonic()-t0)*1000:.0f}ms", flush=True)
            res = subprocess.run([
                BENCH_BIN,
                "-mode=remote",
                f"-grpc-addr={grpc_addr}",
                f"-http-addr={http_addr}",
                f"-token={token}",
                f"-dim={DIM}",
                f"-ef={EF}",
                "-verify-only=true",
            ], check=False)
            if res.returncode != 0:
                print("=== vector-server-2.log tail ===", flush=True)
                print((ROOT / "vector-server-2.log").read_text()[-2500:], flush=True)
                sys.exit(res.returncode)
            srv_proc.kill()
            srv_proc.wait(timeout=10)
            srv_proc = None
    finally:
        if srv_proc is not None:
            srv_proc.kill()
            srv_proc.wait(timeout=10)
        for p in reversed(servers + metas + [master]):
            p.stop()
        if not KEEP_ROOT:
            shutil.rmtree(ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
