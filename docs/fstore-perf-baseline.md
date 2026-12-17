# `vecdb + FStore` End-to-End Performance Baseline

This document records the reproducible end-to-end performance limits and post-write HNSW catch-up baseline for `vecdb` (`vector-server -tags='fstore fha'`) backed by a real 9-node FStore cluster (5 FServers, 3 FMetas, 1 FMaster, 3-replica `fdatasync` + FHA).

Future optimizations can compare directly against these numbers using the same scripts committed in this repository.

---

## 1. Baseline Environment & Revisions

| Item | Value |
|---|---|
| **Date** | 2026-12-16 |
| **`vecdb` commit** | `900e909` (optimized write path; prior baseline `d4866a8`) |
| **`FStore` commit** | `ac8375a` |
| **Compute** | 8 vCPU ARM64 Ubuntu 24.04 Lima VM (`vecdb-linux`, Apple `vz` + `virtiofs`, 12 GiB RAM) on Apple Silicon macOS |
| **FStore Topology** | 9 processes: 5 `chunk_server` (3-replica `fdatasync`), 3 `fmeta` (2 shards), 1 `fmaster` (FHA), `space` chunk size `4 MiB`, `17` PGs |
| **Vector Workload** | 128-dim unit-sphere `f32` vectors (`HNSW_QUANTIZATION=f32`, `M=16`, `EFConstruction=200`, `ef_search=64`, `HNSW_EXACT_THRESHOLD=64`) |
| **Write-Path Config** | `FSTORE_WRITE_BLOCK_BYTES=4194304`, `VECDB_MUTATION_GROUP_RECORDS=512`, `VECDB_MUTATION_GROUP_BYTES=16777216`, `FSTORE_PARTITION_DOMAINS=true` (when `PARTITIONS > 1`), `VBS2` binary journal frames, `VBR1`/`VBE1`/`VBK1` lossless binary record/WAL/receipt codec |

---

## 2. How to Reproduce

### 2.1 Build Binaries (Linux / `vecdb-linux` VM)

```bash
export PATH="/usr/local/go/bin:$PATH"
export CGO_ENABLED=1
export CGO_CPPFLAGS="-I/path/to/FStore/bindings/c/include"
export CGO_LDFLAGS="-L/opt/fstore/lib -Wl,-rpath,/opt/fstore/lib"
export LD_LIBRARY_PATH="/opt/fstore/lib:${LD_LIBRARY_PATH:-}"
export GOWORK=/tmp/vecdb-fstore.work   # pointing to vecdb + FStore/bindings/go

go build -tags="fstore fha" -o /tmp/vector-server-fha ./cmd/vector-server
go build -o /tmp/vecdb-e2ebench ./scripts/e2ebench
go build -o /tmp/vecdb-catchupbench ./scripts/fstore-catchupbench
```

### 2.2 Run the Full Performance Limits & HNSW Catch-Up Suite

```bash
python3 scripts/fstore-perf-limits.py \
  /path/to/FStore \
  "$HOME/build-fstore" \
  /tmp/vector-server-fha \
  /tmp/vecdb-e2ebench \
  /tmp/vecdb-catchupbench \
  --report-out /tmp/vecdb-fstore-perf-report.json
```

Useful flags & standalone runners:
- `--skip-read` — run only the 8-partition peak durable write & HNSW catch-up suite (3 cases)
- `--duration 5s` — adjust write burst duration per case
- `BENCH_QPS=0 python3 scripts/fstore-e2ebench.py ...` — run only the unthrottled read + single-partition E2E suite (with `SIGKILL` cold-start recovery verification)

---

## 3. Baseline Results

### 3.1 Unthrottled Read Performance Limits (`PARTITIONS=1`, `target=0`, 10,000 × 128d `f32`, 128w / 8 clients)

| Scenario | Peak QPS | Errors | P50 | P95 | P99 | P99.9 |
|---|---:|---:|---:|---:|---:|---:|
| `fstore+grpc`: Primary Point Get (FStore state) | **191,130 QPS** | 0 | `525 µs` | `1.64 ms` | `3.00 ms` | `4.72 ms` |
| `fstore+grpc`: Primary Filtered-Exact (`rare=0`) | **118,618 QPS** | 0 | `869 µs` | `2.59 ms` | `4.76 ms` | `7.15 ms` |
| `fstore+http`: Primary Filtered-Exact (`rare=0`) | **95,738 QPS** | 0 | `1.08 ms` | `3.48 ms` | `5.10 ms` | `7.92 ms` |
| `fstore+grpc`: Primary ANN Search (`ef=64`) | **68,564 QPS** | 0 | `1.67 ms` | `4.05 ms` | `6.88 ms` | `9.99 ms` |
| `fstore+http`: Primary ANN Search (`ef=64`) | **57,459 QPS** | 0 | `2.15 ms` | `4.71 ms` | `6.98 ms` | `11.19 ms` |

Also verified on `PARTITIONS=1` (same run):
- Durable 10k Seed (64w): **14,589 writes/s** (`685 ms`) | Durable FStore Checkpoint: `905 ms`
- Single-partition Durable Single Put (256w): **19,406 writes/s** (P50=`12.3 ms`, P99=`29.4 ms`, errs=0)
- Single-partition Durable `PutBatch` x128 (16w): **22,367 writes/s** (P50=`71.1 ms`, errs=0)
- Post-`SIGKILL` cold-start recovery from FStore: **PASS**

### 3.2 Multi-Partition Peak Durable Write Limits (`PARTITIONS=8`, `FSTORE_PARTITION_DOMAINS=true`, 3-replica `fdatasync`)

| Scenario (5s unthrottled burst) | Written (5s) | Peak Write QPS | Errors | RPC P50 | RPC P99 |
|---|---:|---:|---:|---:|---:|
| `PutBatch` x256 (48w, hot 4096 keys) | 377,856 – 431,616 | **74,402 – 84,946 writes/s** | 0 | `137 – 155 ms` | `288 – 330 ms` |
| `PutBatch` x256 (48w, 100% unique new IDs) | 363,008 | **70,907 writes/s** | 0 | `170.4 ms` | `364.8 ms` |
| `PutBatch` x128 (48w, hot 4096 keys) | ~231,570 | **46,314 writes/s** | 0 | `126.1 ms` | `267.3 ms` |
| Single `Put` (512w, hot 4096 keys) | ~149,255 | **29,851 writes/s** | 0 | `11.8 ms` | `63.5 ms` |
| Single `Put` (512w, 100% unique new IDs) | 126,891 | **25,192 writes/s** | 0 | `15.3 ms` | `62.4 ms` |

### 3.3 Write-Path Optimization Delta (`d4866a8` vs `900e909`)

| Metric (Real 9-node FStore, 3-replica `fdatasync`) | Before (`d4866a8`, `PARTITIONS=1`) | After (`900e909`, `PARTITIONS=8`) | Speedup |
|---|---:|---:|---:|
| Durable Single `Put` | 6,173 writes/s | **29,851 writes/s** | **4.84×** |
| Durable `PutBatch` | N/A | **70,907 – 84,946 writes/s** | **>11× – 13×** vs single-Put baseline |
| 10,000-record Durable Seed (64w) | 6,378 writes/s (1.57s) | **12,013 – 14,589 writes/s** (685–832ms) | **1.88× – 2.29×** |

---

## 4. Post-Write HNSW Catch-Up & Final Record ANN Visibility

Methodology (`scripts/fstore-catchupbench`):
1. Sustain an unthrottled 5-second write burst across all 8 partitions.
2. Immediately upon stopping writers, write 1 unique unit-sphere sentinel vector to **every** partition (`p=0..7`), recording `t_stop` when the last sentinel `Put` is durably ACKed.
3. Immediately issue a strong `Point Get` on the final sentinel.
4. Poll normal `ANN Search` (`ef=64`, `K=5`, **without** `MinVisible`) and filtered `Exact Search` every `50 ms` until every partition's final sentinel is returned as top-1 (`dist < 1e-4`).

| 5s Peak Burst Scenario | `Point Get` After Stop | Last Record **ANN (`ef=64`) Visible** | **8/8 Partitions Caught Up** | Effective 8-Partition HNSW Build Rate |
|---|---:|---:|---:|---:|
| Single `Put` 100% unique (`25,192/s`, 126,891 vecs) | **Instant** (`326 µs`) | **`392 ms`** (`8/8` ANN) | **`392 ms`** | **23,373 vec/s** |
| `PutBatch` x256 hot 4096 keys (`74,402/s`, 377,856 ops) | **Instant** (`186 µs`) | **`3.19 s`** (`8/8` ANN) | **`3.46 s`** | **44,231 rec/s** |
| `PutBatch` x256 hot 4096 keys (`84,946/s`, 431,616 ops) | **Instant** (`172 µs`) | **`3.44 s`** (`8/8` ANN) | **`3.96 s`** | **47,762 rec/s** |
| `PutBatch` x256 100% unique (`70,907/s`, 363,008 vecs) | **Instant** (`293 µs`) | **`10.35 s`** (`8/8` ANN) | **`10.40 s`** | **23,384 vec/s** |

### Empirical Catch-Up Law

On 8 vCPUs (`128d f32`, `M=16, EFConstruction=200`), background 8-partition HNSW indexing sustains a consistent rate $I$:
- **100% unique new inserts**: $I \approx 23{,}380\text{ vec/s}$
- **Hot-key overwrites**: $I \approx 44{,}000\text{–}48{,}000\text{ rec/s}$

For a burst at durable write rate $W$ lasting $T$ seconds:
- If $W \le I$: virtually zero WAL backlog accumulates; normal ANN sees the last write within one 500ms `Sync` tick (`~390 ms`), and `Point Get` is immediate (`< 1 ms`).
- If $W > I$: the post-stop HNSW catch-up time follows:

$$t_{\text{catchup}} \approx T \cdot \frac{W - I}{I}$$

(e.g., $5.12\text{ s} \times \frac{70.9 - 23.4}{23.4} \approx 10.39\text{ s}$, matching the measured `10.35 s – 10.40 s`).

### 4.1 Growing Flat Buffer + Async HNSW Seal (`HNSW_GROWING_FLAT=true`)

Enabling `HNSW_GROWING_FLAT=true` decouples WAL ingestion from synchronous C++ HNSW graph construction by absorbing incoming writes into an in-memory flat `f32` buffer merged with HNSW during search while sealing asynchronously in paced batches:

| 5s Peak Burst (`PARTITIONS=8`, `HNSW_GROWING_FLAT=true`) | Written (5s) | Peak Write QPS | Errors | Last Record **ANN (`ef=64`) Visible** | **8/8 Partitions Caught Up** | Catch-Up Speedup |
|---|---:|---:|---:|---:|---:|---:|
| `PutBatch` x256 hot 4096 keys | 437,760 | **86,467 writes/s** | 0 | **`678 ms`** | **`742 ms`** | **5.1× – 5.3× faster** |
| `PutBatch` x256 100% unique new IDs | 283,648 | **55,101 writes/s** | 0 | **`1.03 s`** | **`1.03 s`** | **10.0× faster** (`10.35 s → 1.03 s`) |
| Single `Put` 512w 100% unique new IDs | 134,533 | **26,818 writes/s** | 0 | **`546 ms`** | **`546 ms`** | Near-zero backlog |

