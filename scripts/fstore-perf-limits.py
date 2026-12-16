#!/usr/bin/env python3
"""Reproducible end-to-end performance limits & HNSW catch-up benchmark suite
for vecdb (vector-server -tags='fstore fha') backed by a real 9-node FStore
cluster (5 FServers, 3 FMetas, 1 FMaster, 3-replica fdatasync + FHA).

Suites executed:
  1. Unthrottled Read Limits (PARTITIONS=1, target=0 QPS via scripts/fstore-e2ebench.py)
  2. Peak Durable Write Limits + Stop-Write -> HNSW Catch-Up -> Final Record ANN
     Readability (PARTITIONS=8, FSTORE_PARTITION_DOMAINS=true, 4 MiB write blocks):
       - Case 1: PutBatch x256 (Hot 4096 keys)
       - Case 2: PutBatch x256 (100% Unique New Vectors)
       - Case 3: Single Put (512w, 100% Unique New Vectors)

Usage:
  python3 scripts/fstore-perf-limits.py FSTORE_SOURCE FSTORE_BUILD SERVER_BIN E2EBENCH_BIN CATCHUPBENCH_BIN [--report-out report.json] [--skip-read] [--duration 5s]
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.request


def run_catchup_case(addresses, server_bin, catchup_bin, root, title, partitions, namespace, dim, probe_args, bootstrap):
    http_addr = addresses["endpoint"]()
    grpc_addr = addresses["endpoint"]()
    journal_addr = addresses["endpoint"]()
    token = "vecdb-fstore-perf-limits-secret-token"
    env = dict(
        os.environ,
        STORAGE_BACKEND="fstore",
        FSTORE_MASTER=addresses["master"],
        FSTORE_POOL="vecdb",
        FSTORE_BUCKET="vecdb-perf-limits-objects",
        FSTORE_WRITE_BLOCK_BYTES=os.environ.get("PERF_WRITE_BLOCK_BYTES", "4194304"),
        FSTORE_PARTITION_DOMAINS="true" if partitions > 1 else "false",
        VECDB_MUTATION_GROUP_RECORDS=os.environ.get("PERF_GROUP_RECORDS", "512"),
        VECDB_MUTATION_GROUP_BYTES=os.environ.get("PERF_GROUP_BYTES", "16777216"),
        FSTORE_FHA_VOTERS=",".join(addresses["servers"]),
        FSTORE_FHA_BOOTSTRAP="true" if bootstrap else "false",
        FSTORE_JOURNAL_LISTEN=journal_addr,
        FSTORE_JOURNAL_ADVERTISE=journal_addr,
        DATA_BACKEND="txn",
        NAMESPACE=namespace,
        DIMENSION=str(dim),
        PARTITIONS=str(partitions),
        HNSW_QUANTIZATION=os.environ.get("PERF_QUANT", "f32"),
        HNSW_EXACT_THRESHOLD="64",
        LISTEN_ADDR=http_addr,
        GRPC_LISTEN_ADDR=grpc_addr,
        API_TOKEN=token,
    )
    print(f"\n--- {title} (PARTITIONS={partitions}, ns={namespace}) ---", flush=True)
    srv_log = root / f"srv-{namespace}.log"
    with srv_log.open("w") as log:
        srv = subprocess.Popen([server_bin], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 60
            while True:
                try:
                    req = urllib.request.Request(f"http://{http_addr}/healthz", headers={"Authorization": f"Bearer {token}"})
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        if resp.status == 200:
                            break
                except Exception:
                    if srv.poll() is not None or time.monotonic() > deadline:
                        print(srv_log.read_text()[-2000:], flush=True)
                        raise
                    time.sleep(0.1)
            res = subprocess.run(
                [
                    catchup_bin,
                    f"-grpc-addr={grpc_addr}",
                    f"-token={token}",
                    f"-dim={dim}",
                    f"-partitions={partitions}",
                    "-json=true",
                    *probe_args,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if res.returncode != 0:
                print(res.stdout, flush=True)
                print(res.stderr, file=sys.stderr, flush=True)
                print(srv_log.read_text()[-2000:], flush=True)
                sys.exit(res.returncode)
            rep = json.loads(res.stdout)
            print(
                f"RESULT[{rep['label']}]: written={rep['written']} errs={rep['errors']} "
                f"dur={rep['burst_duration_ms']:.0f}ms | WRITE_QPS={rep['write_qps']:.0f}/s | "
                f"RPC_P50={rep['rpc_p50_ms']:.2f}ms RPC_P99={rep['rpc_p99_ms']:.2f}ms",
                flush=True,
            )
            print(
                f"CATCHUP[{rep['label']}]: point_get_ok={rep['point_get_ok']} ({rep['point_get_latency_us']:.0f}us) | "
                f"idx={rep['idx_caught_up']}/{rep['partitions']} ann={rep['ann_visible']}/{rep['partitions']} | "
                f"last_record_ANN={rep['last_record_ann_ms']:.0f}ms | all_parts={rep['all_parts_caught_up_ms']:.0f}ms | "
                f"eff_HNSW={rep['effective_hnsw_rec_per_s']:.0f} rec/s",
                flush=True,
            )
            return rep
        finally:
            srv.kill()
            srv.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser(description="Run vecdb+FStore performance limits & HNSW catch-up suite")
    parser.add_argument("fstore_source")
    parser.add_argument("fstore_build")
    parser.add_argument("server_bin")
    parser.add_argument("e2ebench_bin")
    parser.add_argument("catchupbench_bin")
    parser.add_argument("--report-out", default="", help="Optional path to write JSON report")
    parser.add_argument("--skip-read", action="store_true", help="Skip Suite 1 (unthrottled read limits)")
    parser.add_argument("--duration", default="5s", help="Write burst duration per catch-up case (default: 5s)")
    parser.add_argument("--read-duration", default="3s", help="Duration per read scenario (default: 3s)")
    parser.add_argument("--dim", type=int, default=128, help="Vector dimension (default: 128)")
    parser.add_argument("--write-partitions", type=int, default=8, help="Partitions for write suite (default: 8)")
    parser.add_argument("--keep-root", default="", help="Optional artifact directory to retain")
    args = parser.parse_args()

    source = Path(args.fstore_source).resolve()
    server_bin = str(Path(args.server_bin).resolve())
    e2ebench_bin = str(Path(args.e2ebench_bin).resolve())
    catchup_bin = str(Path(args.catchupbench_bin).resolve())
    repo_root = Path(__file__).resolve().parent.parent

    full_report = {
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "dim": args.dim,
        "write_partitions": args.write_partitions,
        "duration": args.duration,
        "read_suite_ran": not args.skip_read,
        "catchup_cases": [],
    }

    # Suite 1: Unthrottled Read Limits (PARTITIONS=1, target=0 QPS)
    if not args.skip_read:
        print("=== Suite 1: Unthrottled Read & Single-Partition Limits (PARTITIONS=1, BENCH_QPS=0) ===", flush=True)
        read_env = dict(
            os.environ,
            BENCH_PARTITIONS="1",
            BENCH_PARTITION_DOMAINS="false",
            BENCH_WRITE_BLOCK_BYTES="4194304",
            BENCH_GROUP_RECORDS="512",
            BENCH_RECORDS=os.environ.get("BENCH_RECORDS", "10000"),
            BENCH_DIM=str(args.dim),
            BENCH_EF="64",
            BENCH_QPS="0",
            BENCH_DURATION=args.read_duration,
            BENCH_WORKERS="128",
            BENCH_CLIENTS="8",
            BENCH_WRITE_WORKERS="256",
            BENCH_WRITE_BATCH_WORKERS="16",
            BENCH_WRITE_BATCH_SIZE="128",
            BENCH_WRITE_ONLY="false",
        )
        res = subprocess.run(
            [
                sys.executable,
                str(repo_root / "scripts" / "fstore-e2ebench.py"),
                str(source),
                args.fstore_build,
                server_bin,
                e2ebench_bin,
            ],
            env=read_env,
            check=False,
        )
        if res.returncode != 0:
            sys.exit(res.returncode)

    # Suite 2: Multi-Partition Peak Durable Write + Stop-Write HNSW Catch-Up
    print("\n=== Suite 2: Multi-Partition Peak Durable Write & HNSW Catch-Up Suite ===", flush=True)
    root = Path(args.keep_root).resolve() if args.keep_root else Path(f"/tmp/vecdb-perf-limits-{int(time.time())}")
    root.mkdir(parents=True, exist_ok=False)

    sys.path.insert(0, str(source / "tests/integration"))
    sys.argv = [sys.argv[0], args.fstore_build]
    from fmaster import BUILD, Process, endpoint

    raw_addrs = [endpoint() for _ in range(9)]
    servers, metas = [], []
    lines = ['cluster_id: "vecdb-perflimits"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, raw_addrs[i], f"--server-id=s{i}"], raw_addrs[i], root / f"server-{i}.log"))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{raw_addrs[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{raw_addrs[6+i]}" }}')
        metas.append(Process([BUILD / "fmeta", f"--data-dir={root / f'meta-{i}'}", f"--listen={raw_addrs[6+i]}", f"--node-id=m{i}", "--cluster-id=vecdb-perflimits", "--config-timeout-ms=10000"], raw_addrs[6+i], root / f"meta-{i}.log"))
    lines += ['metadata { routing_version: 2 capacity: 4194304', *(f'voter_endpoints: "{a}"' for a in raw_addrs[:5]), '}']
    topology = root / "topology.pbtxt"
    topology.write_text("\n".join(lines))
    fha = root / "master.pbtxt"
    fha.write_text("\n".join([
        'node_id: "master"', 'bucket_count: 1', 'capacity: 4194304',
        'rpc_timeout_ms: 100', 'heartbeat_interval_ms: 100', 'election_timeout_ms: 1000',
        *(f'meta_endpoints: "{a}"' for a in raw_addrs[:5]),
        'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
    ]))
    master = Process([
        BUILD / "fmaster", f"--data-dir={root / 'master'}", f"--listen={raw_addrs[5]}",
        f"--config={topology}", f"--fha-config={fha}",
        "--heartbeat-interval-ms=100", "--heartbeat-timeout-ms=3000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000",
    ], raw_addrs[5], root / "master.log")

    def call(tool, address, *cargs):
        r = subprocess.run([BUILD / tool, address, *map(str, cargs)], capture_output=True, timeout=15)
        assert r.returncode == 0, (tool, cargs, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def state():
        return call("fmaster_cli", raw_addrs[5], "list")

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

    try:
        for p in servers + metas + [master]:
            p.start()
        call("fha_cli", raw_addrs[5], "bootstrap", 0)
        call("fha_cli", raw_addrs[5], "campaign", 0)
        eventually(lambda: all(s["online"] for s in state()["servers"]), "FServers online")
        call("fmaster_cli", raw_addrs[5], "space-create", "vecdata", 3, 4194304, "--placement=single-dc", "--initial-pgs=17")
        pool = call("fmaster_cli", raw_addrs[5], "pool-create", "vecdb", "vecdata", "--shards=2")["pool"]
        expected = set(pool["shard_ids"])
        eventually(lambda: set(leaders()) == expected, "FMeta leaders")
        print(f"FStore 9-node cluster ready: master={raw_addrs[5]} pool=vecdb shards={sorted(expected)}", flush=True)

        addr_ctx = {"master": raw_addrs[5], "servers": raw_addrs[:5], "endpoint": endpoint}
        cases = [
            (
                "Case 1: Peak PutBatch x256 (Hot 4096 keys)",
                "case1",
                True,
                ["-label=batch256-hot", "-mode=batch", "-key-mode=hot", "-hot-keys=4096", "-batch-size=256", "-workers=48", "-clients=8", f"-duration={args.duration}"],
            ),
            (
                "Case 2: Peak PutBatch x256 (100% Unique New Vectors)",
                "case2",
                False,
                ["-label=batch256-unique", "-mode=batch", "-key-mode=unique", "-batch-size=256", "-workers=48", "-clients=8", f"-duration={args.duration}"],
            ),
            (
                "Case 3: Peak Single Put (512w, 100% Unique New Vectors)",
                "case3",
                False,
                ["-label=single512-unique", "-mode=single", "-key-mode=unique", "-workers=512", "-clients=8", f"-duration={args.duration}"],
            ),
        ]
        for title, ns, bootstrap, probe_args in cases:
            rep = run_catchup_case(addr_ctx, server_bin, catchup_bin, root, title, args.write_partitions, ns, args.dim, probe_args, bootstrap)
            full_report["catchup_cases"].append(rep)
    finally:
        for p in reversed(servers + metas + [master]):
            p.stop()
        if not args.keep_root:
            shutil.rmtree(root, ignore_errors=True)

    if args.report_out:
        out_path = Path(args.report_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(full_report, indent=2) + "\n")
        print(f"\nSaved JSON report to {out_path}", flush=True)


if __name__ == "__main__":
    main()
