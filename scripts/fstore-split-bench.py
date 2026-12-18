#!/usr/bin/env python3
"""End-to-end Online Shard Split & Hotspot Isolation Benchmark on a real 9-node FStore cluster.

Measures live HTTP Search + Write throughput, P50/P99 latency, and zero-error guarantees:
  1. Pre-Split (1 giant hot shard, uniform & skewed hotspot traffic)
  2. DURING live cascading HTTP /topology/split (1 -> 2 -> 4 shards, writing .vseg blobs to FStore)
  3. Post-Split (4 shards with n_probe=0 broadcast, n_probe=2, n_probe=1 uniform & skewed hotspot)

Usage:
  python3 scripts/fstore-split-bench.py /path/to/FStore "$HOME/build-fstore" /tmp/vector-server-fha
"""

from __future__ import annotations

import http.client
import json
import math
import os
import random
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path


def main() -> int:
    if len(sys.argv) < 4:
        sys.stderr.write(__doc__ or "")
        return 2

    source = Path(sys.argv[1]).resolve()
    build_arg = sys.argv[2]
    server_bin = str(Path(sys.argv[3]).resolve())
    root = Path(f"/tmp/vecdb-fstore-split-bench-{int(time.time())}")
    root.mkdir(parents=True)

    sys.path.insert(0, str(source / "tests/integration"))
    sys.argv = [sys.argv[0], build_arg]
    from fmaster import BUILD, Process, endpoint

    addresses = [endpoint() for _ in range(9)]
    api_token = "e2e-split-root-token-12345"

    servers, metas = [], []
    lines = ['cluster_id: "vecdb-split-e2e"', "scheduling { replicas: 3 }"]
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        servers.append(
            Process(
                [BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}"],
                addresses[i],
                root / f"server-{i}.log",
            )
        )
        lines.append(
            f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}'
        )
    for i in range(3):
        meta_dir = root / f"meta-{i}"
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6 + i]}" }}')
        metas.append(
            Process(
                [
                    BUILD / "fmeta",
                    f"--data-dir={meta_dir}",
                    f"--listen={addresses[6 + i]}",
                    f"--node-id=m{i}",
                    "--cluster-id=vecdb-split-e2e",
                    "--config-timeout-ms=10000",
                ],
                addresses[6 + i],
                root / f"meta-{i}.log",
            )
        )
    lines += [
        "metadata { routing_version: 2 capacity: 4194304",
        *(f'voter_endpoints: "{a}"' for a in addresses[:5]),
        "}",
    ]
    topo_file = root / "topology.pbtxt"
    fha_file = root / "master.pbtxt"
    master_dir = root / "master"
    topo_file.write_text("\n".join(lines))
    fha_file.write_text(
        "\n".join(
            [
                'node_id: "master"',
                "bucket_count: 1",
                "capacity: 4194304",
                "rpc_timeout_ms: 100",
                "heartbeat_interval_ms: 100",
                "election_timeout_ms: 1000",
                *(f'meta_endpoints: "{a}"' for a in addresses[:5]),
                'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
            ]
        )
    )
    master = Process(
        [
            BUILD / "fmaster",
            f"--data-dir={master_dir}",
            f"--listen={addresses[5]}",
            f"--config={topo_file}",
            f"--fha-config={fha_file}",
            "--heartbeat-interval-ms=100",
            "--heartbeat-timeout-ms=3000",
            "--probe-timeout-ms=200",
            "--recovery-interval-ms=60000",
        ],
        addresses[5],
        root / "master.log",
    )

    def call_cli(tool: str, address: str, *args: object):
        r = subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=15)
        assert r.returncode == 0, (tool, args, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def eventually(fn, reason: str, timeout: float = 30.0):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            v = fn()
            if v:
                return v
            time.sleep(0.1)
        raise AssertionError(reason)

    def http_json(base_url: str, method: str, path: str, body=None, timeout: float = 30.0):
        raw = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Authorization": f"Bearer {api_token}", "Accept": "application/json"}
        if raw is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(base_url + path, data=raw, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read().decode("utf-8")
            return json.loads(data) if data else {}

    srv_proc = None
    try:
        for p in servers + metas + [master]:
            p.start()
        call_cli("fha_cli", addresses[5], "bootstrap", 0)
        call_cli("fha_cli", addresses[5], "campaign", 0)
        eventually(
            lambda: all(s["online"] for s in call_cli("fmaster_cli", addresses[5], "list")["servers"]),
            "FServers online",
        )
        call_cli(
            "fmaster_cli", addresses[5], "space-create", "vecdata", 3, 4194304, "--placement=single-dc", "--initial-pgs=17"
        )
        pool = call_cli("fmaster_cli", addresses[5], "pool-create", "vecdb", "vecdata", "--shards=2")["pool"]
        expected = set(pool["shard_ids"])
        eventually(
            lambda: {
                s["shard_id"]
                for m in call_cli("fmaster_cli", addresses[5], "list")["fmetas"]
                if m["ready"] and m["online"]
                for s in m["shards"]
                if s["leader"] and not s["error"]
            }
            == expected,
            "FMeta leaders",
        )

        http_addr = endpoint()
        grpc_addr = endpoint()
        journal_addr = endpoint()
        base_url = f"http://{http_addr}"
        srv_env = dict(
            os.environ,
            STORAGE_BACKEND="fstore",
            FSTORE_MASTER=addresses[5],
            FSTORE_POOL="vecdb",
            FSTORE_BUCKET="vecdb-split-e2e-objects",
            FSTORE_WRITE_BLOCK_BYTES="4194304",
            FSTORE_PARTITION_DOMAINS="true",
            FSTORE_FHA_VOTERS=",".join(addresses[:5]),
            FSTORE_FHA_BOOTSTRAP="true",
            FSTORE_JOURNAL_LISTEN=journal_addr,
            FSTORE_JOURNAL_ADVERTISE=journal_addr,
            DATA_BACKEND="txn",
            NAMESPACE="split-e2e",
            DIMENSION="64",
            PARTITIONS="2",
            LISTEN_ADDR=http_addr,
            GRPC_LISTEN_ADDR=grpc_addr,
            API_TOKEN=api_token,
        )
        srv_log = root / "vector-server.log"
        with srv_log.open("w") as log:
            srv_proc = subprocess.Popen([server_bin], env=srv_env, stdout=log, stderr=subprocess.STDOUT)
            for _ in range(120):
                try:
                    http_json(base_url, "GET", "/healthz", timeout=2.0)
                    break
                except Exception:
                    time.sleep(0.25)
            else:
                raise RuntimeError("server timeout:\n" + srv_log.read_text())

            dim = 64
            http_json(
                base_url,
                "POST",
                "/v1/tenants",
                {
                    "id": "perf",
                    "quota": {
                        "max_collections": 8,
                        "max_vectors": 1000000,
                        "max_memory_bytes": 4294967296,
                        "max_write_qps": 100000,
                        "max_read_qps": 100000,
                        "max_concurrent_queries": 512,
                    },
                },
            )
            http_json(
                base_url,
                "POST",
                "/v1/tenants/perf/collections",
                {
                    "name": "hotcol",
                    "dimension": dim,
                    "initial_shards": 1,
                    "config": {
                        "m": 16,
                        "ef_construction": 128,
                        "ef_search": 64,
                        "exact_threshold": 32,
                        "max_candidates": 1024,
                        "metric": "cosine",
                        "quantization": "f32",
                    },
                    "split_merge_policy": {
                        "max_shard_nodes": 1500,
                        "merge_max_nodes": 400,
                        "min_split_balance": 0.2,
                        "max_concurrent_tasks": 2,
                        "default_n_probe": 2,
                    },
                },
            )

            rng = random.Random(2026)

            def unit_vec(src):
                n = math.sqrt(sum(x * x for x in src))
                return [round(x / n, 6) for x in src]

            centers = [unit_vec([rng.gauss(0, 1) for _ in range(dim)]) for _ in range(4)]

            def cluster_vec(c: int):
                return unit_vec([x + 0.12 * rng.gauss(0, 1) for x in centers[c]])

            def seed_worker(start: int, end: int) -> None:
                conn = http.client.HTTPConnection(http_addr, timeout=15)
                hdrs = {"Authorization": f"Bearer {api_token}", "Content-Type": "application/json"}
                for i in range(start, end):
                    body = json.dumps(
                        {
                            "request_id": f"seed-{i}",
                            "vector": cluster_vec(i % 4),
                            "payload": {"cluster": f"c{i % 4}"},
                        }
                    )
                    conn.request("PUT", f"/v1/tenants/perf/collections/hotcol/vectors/s-{i:05d}", body=body, headers=hdrs)
                    resp = conn.getresponse()
                    resp.read()
                    assert resp.status == 200, resp.status
                conn.close()

            t_seed = time.monotonic()
            threads = [threading.Thread(target=seed_worker, args=(w * 250, (w + 1) * 250)) for w in range(16)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
            print(f"Seeded 4,000 x 64d vectors into 1 shard over FStore in {time.monotonic() - t_seed:.2f}s")

            q_vecs = [cluster_vec(i % 4) for i in range(64)]
            write_counter = [0]
            write_lock = threading.Lock()

            def run_window(label: str, duration: float, n_probe: int, hot_skew: bool = False, split_fn=None):
                stop = [False]
                r_lats, w_lats = [], []
                r_err, w_err = [0], [0]
                lock = threading.Lock()

                def reader(wid: int) -> None:
                    conn = http.client.HTTPConnection(http_addr, timeout=15)
                    hdrs = {"Authorization": f"Bearer {api_token}", "Content-Type": "application/json"}
                    local = []
                    idx = wid
                    while not stop[0]:
                        q_idx = (1 + (idx % 3)) if hot_skew else (idx % len(q_vecs))
                        body = json.dumps({"vector": q_vecs[q_idx], "k": 10, "n_probe": n_probe})
                        idx += 1
                        t0 = time.monotonic()
                        conn.request("POST", "/v1/tenants/perf/collections/hotcol/search", body=body, headers=hdrs)
                        resp = conn.getresponse()
                        resp.read()
                        local.append((time.monotonic() - t0) * 1000.0)
                        if resp.status != 200:
                            with lock:
                                r_err[0] += 1
                    conn.close()
                    with lock:
                        r_lats.extend(local)

                def writer(wid: int) -> None:
                    conn = http.client.HTTPConnection(http_addr, timeout=15)
                    hdrs = {"Authorization": f"Bearer {api_token}", "Content-Type": "application/json"}
                    local = []
                    while not stop[0]:
                        with write_lock:
                            write_counter[0] += 1
                            seq = write_counter[0]
                        w_idx = 0 if hot_skew else (seq % len(q_vecs))
                        body = json.dumps(
                            {
                                "request_id": f"live-{seq}",
                                "vector": q_vecs[w_idx],
                                "payload": {"cluster": f"c{w_idx % 4}"},
                            }
                        )
                        t0 = time.monotonic()
                        conn.request(
                            "PUT", f"/v1/tenants/perf/collections/hotcol/vectors/live-{seq:06d}", body=body, headers=hdrs
                        )
                        resp = conn.getresponse()
                        resp.read()
                        local.append((time.monotonic() - t0) * 1000.0)
                        if resp.status != 200:
                            with lock:
                                w_err[0] += 1
                    conn.close()
                    with lock:
                        w_lats.extend(local)

                workers = [threading.Thread(target=reader, args=(i,)) for i in range(16)] + [
                    threading.Thread(target=writer, args=(i,)) for i in range(4)
                ]
                t_start = time.monotonic()
                for th in workers:
                    th.start()
                try:
                    if split_fn:
                        split_fn()
                    else:
                        time.sleep(duration)
                finally:
                    stop[0] = True
                    for th in workers:
                        th.join()
                elapsed = time.monotonic() - t_start
                r_lats.sort()
                w_lats.sort()

                def pct(arr, p: float) -> float:
                    return arr[int((len(arr) - 1) * p)] if arr else 0.0

                st = http_json(base_url, "GET", "/v1/tenants/perf/collections/hotcol/stats")
                shards = len(st.get("shard_live") or {})
                print(
                    f"{label:<40} | dur={elapsed:4.2f}s | sh={shards} | "
                    f"HTTP_READ={len(r_lats) / elapsed:6.0f}/s (P50={pct(r_lats, 0.5):5.2f}ms P99={pct(r_lats, 0.99):6.2f}ms err={r_err[0]}) | "
                    f"HTTP_WRITE={len(w_lats) / elapsed:5.0f}/s (P50={pct(w_lats, 0.5):5.2f}ms P99={pct(w_lats, 0.99):6.2f}ms err={w_err[0]})"
                )
                return st

            print("\n=== Live 9-Node FStore + vector-server-fha Online Split Under Concurrent HTTP R+W Load ===")
            run_window("1) Pre-Split (1 shard, uniform)", 1.5, 1)
            run_window("2) Pre-Split (1 shard, HOT C0 skew)", 1.5, 1, hot_skew=True)

            def do_splits() -> None:
                t0 = time.monotonic()
                res1 = http_json(
                    base_url, "POST", "/v1/tenants/perf/collections/hotcol/topology/split", {"shard_id": "index-0000"}
                )
                src1 = res1.get("sources")
                tgt1 = res1.get("targets") or []
                print(f"   [FStore Online Split 1->2 completed in {(time.monotonic() - t0) * 1000:.0f}ms: {src1} -> {tgt1}]")
                for child in tgt1:
                    t1 = time.monotonic()
                    res2 = http_json(
                        base_url, "POST", "/v1/tenants/perf/collections/hotcol/topology/split", {"shard_id": child}
                    )
                    tgt2 = res2.get("targets")
                    print(f"   [FStore Online Split {child} completed in {(time.monotonic() - t1) * 1000:.0f}ms -> {tgt2}]")

            st_after = run_window("3) DURING FStore Splits (1->2->4)", 0, 2, split_fn=do_splits)
            run_window("4) Post-Split (4 shards, n_probe=4 all)", 1.5, 4)
            run_window("5) Post-Split (4 shards, n_probe=2)", 1.5, 2)
            run_window("6) Post-Split (4 shards, n_probe=1)", 1.5, 1)
            run_window("7) Post-Split (4 shards, n_probe=1 HOT!)", 1.5, 1, hot_skew=True)
            print("Final FStore-persisted shard distribution:", st_after.get("shard_live"))
    finally:
        if srv_proc is not None:
            srv_proc.terminate()
            try:
                srv_proc.wait(timeout=3)
            except Exception:
                srv_proc.kill()
        for p in reversed(servers + metas + [master]):
            p.stop()
        shutil.rmtree(root, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
