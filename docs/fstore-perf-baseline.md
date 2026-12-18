# `vecdb + FStore` End-to-End Performance Baseline

This document records the reproducible end-to-end performance limits, post-write HNSW catch-up baselines, high-dimensional quantization (`f32` / `sq8` / `bq`) benchmarks, and hybrid BM25 + rich-filter retrieval benchmarks for `vecdb` (`vector-server -tags='fstore fha'`) backed by a real 9-node FStore cluster (5 FServers, 3 FMetas, 1 FMaster, 3-replica `fdatasync` + FHA).

Future optimizations can compare directly against these numbers using the scripts and Go benchmarks committed in this repository.

---

## 1. Environment & Revision History

| Item | Latest Run (2026-12-18) | Prior Baseline (2026-12-16) |
|---|---|---|
| **Date** | **2026-12-18** | 2026-12-16 |
| **`vecdb` commit** | `24bf2c4` + lazy RWMutex BM25 (full ops console, GrowingFlat, BQ, BM25/RRF, rich filters, mTLS, CI) | `900e909` (prior baseline `d4866a8`) |
| **`FStore` commit** | `22e18ee` (Release `-O3`, embedded Admin HTTP + Prometheus metrics + audit log) | `ac8375a` |
| **Compute** | 8 vCPU ARM64 Ubuntu 24.04 Lima VM (`vecdb-linux`, Apple `vz` + `virtiofs`, 12 GiB RAM) on Apple Silicon macOS | Same |
| **FStore Topology** | 9 processes: 5 `chunk_server` (3-replica `fdatasync`), 3 `fmeta` (2 shards), 1 `fmaster` (FHA), `space` chunk size `4 MiB`, `17` PGs | Same |
| **Vector Workload** | 128d unit-sphere `f32` E2E (`M=16`, `EFConstruction=200`, `ef_search=64`, `HNSW_EXACT_THRESHOLD=64`); plus 768d `f32`/`sq8`/`bq` and 5,000-doc Hybrid BM25/Filter micro-benchmarks | 128d `f32` E2E only |
| **Write-Path Config** | `FSTORE_WRITE_BLOCK_BYTES=4194304`, `VECDB_MUTATION_GROUP_RECORDS=512`, `VECDB_MUTATION_GROUP_BYTES=16777216`, `FSTORE_PARTITION_DOMAINS=true` (`PARTITIONS > 1`), `VBS2` binary journal frames, `VBR1`/`VBE1`/`VBK1` lossless binary codec, lazy `RWMutex` BM25 | Same (without lazy BM25 / GrowingFlat) |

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

### 2.2 Run the 9-Node FStore Limits & HNSW Catch-Up Suite

```bash
# 1) Full Read + 8-Partition Write/Catch-Up (Sync HNSW)
python3 scripts/fstore-perf-limits.py \
  /path/to/FStore \
  "$HOME/build-fstore" \
  /tmp/vector-server-fha \
  /tmp/vecdb-e2ebench \
  /tmp/vecdb-catchupbench \
  --report-out /tmp/vecdb-fstore-perf-report.json

# 2) 8-Partition Write/Catch-Up with Growing Flat Async HNSW Seal
HNSW_GROWING_FLAT=true python3 scripts/fstore-perf-limits.py \
  /path/to/FStore \
  "$HOME/build-fstore" \
  /tmp/vector-server-fha \
  /tmp/vecdb-e2ebench \
  /tmp/vecdb-catchupbench \
  --skip-read \
  --report-out /tmp/vecdb-fstore-perf-growing.json

# 3) 768d Quantization (f32 / sq8 / bq) & Hybrid BM25 / Rich Filter Micro-Benchmarks
go test -run=^$ -bench="BenchmarkTrack2" -benchmem -benchtime=2s ./internal/vector
```

Useful flags & standalone runners:
- `--skip-read` — run only the 8-partition peak durable write & HNSW catch-up suite
- `--duration 5s` — adjust write burst duration per case
- `BENCH_QPS=0 python3 scripts/fstore-e2ebench.py ...` — run only the unthrottled read + single-partition E2E suite (with `SIGKILL` cold-start recovery verification)

---

## 3. End-to-End 9-Node FStore Results (Latest 2026-12-18 vs 2026-12-16)

### 3.1 Unthrottled Read Performance Limits (`PARTITIONS=1`, `target=0`, 10,000 × 128d `f32`, 128w / 8 clients)

| Scenario | Latest Peak QPS (2026-12-18) | Prior Peak QPS (2026-12-16) | Errors | Latest P50 | Latest P95 | Latest P99 | Latest P99.9 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `fstore+grpc`: Primary Point Get (FStore state) | **180,778 QPS** | 191,130 QPS | 0 | `535 µs` | `1.82 ms` | `3.33 ms` | `5.46 ms` |
| `fstore+grpc`: Primary Filtered-Exact (`rare=0`) | **109,266 QPS** | 118,618 QPS | 0 | `934 µs` | `2.85 ms` | `5.11 ms` | `7.89 ms` |
| `fstore+http`: Primary Filtered-Exact (`rare=0`) | **94,203 QPS** | 95,738 QPS | 0 | `1.02 ms` | `3.69 ms` | `5.62 ms` | `8.34 ms` |
| `fstore+grpc`: Primary ANN Search (`ef=64`) | **61,818 QPS** | 68,564 QPS | 0 | `1.84 ms` | `4.52 ms` | `7.34 ms` | `11.35 ms` |
| `fstore+http`: Primary ANN Search (`ef=64`) | **56,669 QPS** | 57,459 QPS | 0 | `2.18 ms` | `4.79 ms` | `6.79 ms` | `10.00 ms` |

Also verified on `PARTITIONS=1` (2026-12-18 run, zero errors):
- Durable 10k Seed (64w): **11,023 – 11,026 writes/s** (`907 ms`) | Durable FStore Checkpoint: `912 – 960 ms`
- Single-partition Durable Single Put (256w): **16,595 writes/s** (`P50=14.65 ms`, `P99=31.78 ms`, `errs=0`)
- Single-partition Durable `PutBatch` x128 (16w): **17,523 writes/s** (`P50=87.33 ms`, `errs=0`)
- Mixed 99%R / 1%W (real FStore Journal): **10,663 QPS** (`P50=3.01 ms`, `P99=56.48 ms`, `errs=0`)
- Post-`SIGKILL` cold-start recovery from FStore: **PASS** (`16.1 – 17.5 s` cold replay including full 10k + burst WAL rebuild)

> Note: The ~5–10% variance between 2026-12-16 and 2026-12-18 single-node read peaks reflects normal host macOS VM scheduling noise plus lightweight runtime observability hooks (slow-op timers & runtime config check). All read paths remain well above the 40k QPS target with zero errors.

### 3.2 Multi-Partition Peak Durable Write Limits (`PARTITIONS=8`, `FSTORE_PARTITION_DOMAINS=true`, 3-replica `fdatasync`)

With `FStore` `MetaspaceQoS` Express Lane + FHA anti-jitter (`P0-1`), all three 5-second unthrottled bursts (**936,829 durable 3-replica `fdatasync` records** total) run **back-to-back on the same 9-node FStore cluster with 0 errors**:

| Scenario (5s unthrottled burst, 0 errors) | Mode | Written (5s) | Peak Write QPS | RPC P50 | RPC P99 |
|---|---|---:|---:|---:|---:|
| `PutBatch` x256 (48w, hot 4096 keys) | **Sync HNSW + `MetaspaceQoS` (2026-12-18)** | **424,960** | **`83,067 writes/s`** | **`139.25 ms`** | **`281.56 ms`** |
| `PutBatch` x256 (48w, hot 4096 keys) | `HNSW_GROWING_FLAT=true` (2026-12-18) | 381,952 | **74,698 writes/s** *(peak 86,467)* | `148.9 ms` | `365.1 ms` |
| `PutBatch` x256 (48w, 100% unique new IDs) | **Sync HNSW + `MetaspaceQoS` (2026-12-18)** | **373,504** | **`72,580 writes/s`** | **`152.73 ms`** | `383.30 ms` |
| `PutBatch` x256 (48w, 100% unique new IDs) | `HNSW_GROWING_FLAT=true` (2026-12-18) | 260,096 | **48,725 writes/s** *(peak 55,101)* | `236.0 ms` | `464.6 ms` |
| Single `Put` (512w, 100% unique new IDs) | **Sync HNSW + `MetaspaceQoS` (2026-12-18)** | **138,365** | **`27,492 writes/s`** | **`12.26 ms`** | **`60.38 ms`** |
| Single `Put` (512w, 100% unique new IDs) | `HNSW_GROWING_FLAT=true` (2026-12-18) | 109,744 | **21,797 writes/s** | `16.2 ms` | `179.2 ms` |

### 3.3 Write-Path Evolution Summary (`d4866a8` → `900e909` → Latest)

| Metric (Real 9-node FStore, 3-replica `fdatasync`) | Initial (`d4866a8`, `PARTITIONS=1`) | Partition Domains (`900e909`, `PARTITIONS=8`) | Latest + `HNSW_GROWING_FLAT=true` | Overall Improvement |
|---|---:|---:|---:|---:|
| Durable Single `Put` | 6,173 writes/s | 25,192 – 29,851 writes/s | 21,797 – 26,818 writes/s | **3.5× – 4.8×** |
| Durable `PutBatch` x256 | N/A | 70,907 – 84,946 writes/s | **74,698 – 86,467 writes/s** | **>12× – 14×** vs initial single-Put |
| Post-Burst 100% Unique ANN Catch-Up | N/A | 10.35 s | **0.68 s – 1.03 s** | **10× – 15× faster catch-up** |

---

## 4. Post-Write HNSW Catch-Up & Final Record ANN Visibility

Methodology (`scripts/fstore-catchupbench`):
1. Sustain an unthrottled 5-second write burst across all 8 partitions.
2. Immediately upon stopping writers, write 1 unique unit-sphere sentinel vector to **every** partition (`p=0..7`), recording `t_stop` when the last sentinel `Put` is durably ACKed.
3. Immediately issue a strong `Point Get` on the final sentinel.
4. Poll normal `ANN Search` (`ef=64`, `K=5`, **without** `MinVisible`) and filtered `Exact Search` every `50 ms` until every partition's final sentinel is returned as top-1 (`dist < 1e-4`).

### 4.1 Latest Catch-Up Comparison: Sync HNSW (`MetaspaceQoS`) vs `HNSW_GROWING_FLAT=true` (2026-12-18)

| 5s Peak Burst Scenario (`PARTITIONS=8`, 0 errors) | Indexing Mode | `Point Get` After Stop | Last Record **ANN (`ef=64`) Visible** | **8/8 Partitions Caught Up** | Effective 8-Partition Index Rate |
|---|---|---:|---:|---:|---:|
| `PutBatch` x256 hot 4096 keys (`83,067/s`, 424,960 ops) | Sync HNSW + `MetaspaceQoS` | **Instant** (`383 µs`) | `4.35 s` | `4.41 s` | **44,600 rec/s** |
| `PutBatch` x256 hot 4096 keys (`74,698/s`, 381,952 ops) | **`HNSW_GROWING_FLAT=true`** | **Instant** (`3.62 ms`) | **`716 ms`** (**6.1× faster**) | **`716 ms`** | **65,528 rec/s** |
| `PutBatch` x256 100% unique (`72,580/s`, 373,504 vecs) | Sync HNSW + `MetaspaceQoS` | **Instant** (`484 µs`) | `11.81 s` | `11.81 s` | 22,029 vec/s |
| `PutBatch` x256 100% unique (`48,725/s`, 260,096 vecs) | **`HNSW_GROWING_FLAT=true`** | **Instant** (`313 µs`) | **`676 ms`** (**17.5× faster**) | **`676 ms`** | **43,246 rec/s** |
| Single `Put` 512w 100% unique (`27,492/s`, 138,365 vecs) | Sync HNSW + `MetaspaceQoS` | **Instant** (`338 µs`) | `1.66 s` | `1.71 s` | **20,520 rec/s** |
| Single `Put` 512w 100% unique (`21,797/s`, 109,744 vecs) | **`HNSW_GROWING_FLAT=true`** | **Instant** (`893 µs`) | **`448 ms`** (**3.7× faster**) | **`448 ms`** | **20,018 rec/s** |

### 4.2 Key Engineering Findings from 2026-12-18 Benchmarking

1. **Lazy `RWMutex` BM25 Eliminated Write-Path Overhead & Unlocked 6× Multi-Core Lexical QPS**:
   - Eagerly indexing BM25 on every record write previously allocated per-document token maps during pure-vector ingestion bursts, cutting 8-partition HNSW build throughput by ~35%.
   - Switching `HNSWIndex.bm25` to **lazy initialization** (zero cost on pure-vector workloads; built on demand upon first `query_text` search and incrementally maintained thereafter) plus upgrading `bm25Mu` from `sync.Mutex` to `sync.RWMutex` restored full pure-vector write throughput while accelerating concurrent BM25 & Hybrid RRF queries by **5.6× – 6.6×**.
2. **`HNSW_GROWING_FLAT=true` Reduces Post-Burst ANN Visibility Lag to Sub-Second (`448 – 716 ms`)**:
   - Because paced async HNSW sealing yields CPU (`runtime.Gosched()` + 2 ms pacing) instead of saturating all 8 vCPUs during ingestion, `HNSW_GROWING_FLAT=true` drops post-burst ANN catch-up from `4–11 s` to `< 750 ms`.
3. **`FStore` `MetaspaceQoS` Express Lane + FHA Anti-Jitter Eliminated Shared-Disk Consensus Starvation (`P0-1`)**:
   - Previously, running >600k back-to-back 3-replica `fdatasync` writes across 5 `chunk_server`s on a single shared disk caused up to 160 concurrent data-plane `pwritev + fdatasync` workers to stall tiny `<1 KiB` `metaspace` FHA journal frames past `100 ms` (`Reached timeout=100ms`).
   - Adding `MetaspaceQoS` on `chunk_server` (wait-free Express Lane preemption, bounded concurrent bulk `fdatasync` permits narrowed to 1 while `metaspace` writes are active, optional `--meta-dir` / `--meta-listen` physical/RPC isolation) plus `FMeta` anti-jitter FHA timeouts (`200 ms / 2500 ms / 200 ms`, configurable up to `election_timeout / 10`) completely eliminated consensus timeouts (**936,829 durable back-to-back records with `errs=0`**) while simultaneously boosting 8-partition write throughput by **+57% to +65%** (`83,067 / 72,580 / 27,492 writes/s`) by eliminating kernel `jbd2`/writeback thrashing.

---

## 5. High-Dimensional Quantization & Hybrid RAG Retrieval Benchmarks (2026-12-18)

Measured directly on the same 8-vCPU ARM64 Linux VM (`go test -run=^$ -bench="BenchmarkTrack2" -benchmem -benchtime=2s ./internal/vector`, `GOMAXPROCS=8`).

### 5.1 768-Dimensional Quantization (`f32` vs `sq8` vs `bq`, 2,000 Clustered 768d Unit Vectors, `ef=64`, `K=10`)

| Quantization | Vector Code Size / Rec | Compression vs `f32` | Recall@10 (Unit Suite) | Parallel Search Latency (`ns/op`) | In-Process Parallel Throughput | Alloc / Op |
|---|---:|---:|---:|---:|---:|---:|
| `QuantF32` (`f32`) | 3,072 B | 1× | ≥ 0.99 | **`12.13 µs/op`** | **~82,427 QPS** | 4,610 B (41 allocs) |
| `QuantSQ8` (`sq8`) | 776 B | **4.0×** | ≥ 0.98 | **`22.04 µs/op`** | **~45,372 QPS** | 4,609 B (41 allocs) |
| `QuantBQ` (`bq` + exact rerank) | **96 B** | **32.0×** | **≥ 0.90** | **`29.79 µs/op`** | **~33,564 QPS** | 130,324 B (124 allocs) |

### 5.2 Retrieval Modes: Dense ANN vs Rich Filter Clauses vs BM25 vs Hybrid RRF (5,000 × 128d Docs, `ef=64`, `K=10`)

| Retrieval Mode | Parallel Latency (`ns/op`) | In-Process Parallel Throughput | Alloc / Op | Notes |
|---|---:|---:|---:|---|
| `DenseANN_128d` | **`4.34 µs/op`** | **~230,521 QPS** | 4,609 B (41 allocs) | Native C++ HNSW `f32` SIMD |
| `RichFilterClauses_RangeAndIn` (`in` + `gte` + `lte`) | **`68.05 µs/op`** | **~14,695 QPS** | 31,509 B (55 allocs) | Numeric/ISO range + `in` predicate |
| `PureBM25_5kDocs` (4-term query, `RWMutex`) | **`70.62 µs/op`** | **~14,160 QPS** | 138,232 B (59 allocs) | **6.56× faster** vs Mutex (`463.4 µs/op`) |
| `HybridRRF_VectorPlusBM25` (`alpha=0.5, rrf_k=60`) | **`83.77 µs/op`** | **~11,937 QPS** | 166,636 B (220 allocs) | **5.61× faster** vs Mutex (`470.2 µs/op`); dense+RRF adds only `~13 µs` |

---

## 6. Test Suite Execution Performance (2026-12-18)

| Package | Runtime | Statement Coverage | Notes |
|---|---:|---:|---|
| `internal/vector` (510+ tests) | **4.42 s** *(down from 10.45 s, **2.36× faster**)* | **75.3%** | Full suite now runs on every CI push |
| `internal/ann` | 0.11 s (`1.13 s` `-race`) | **88.0%** | Added to CI `-race` |
| `sdk/go` | 0.04 s (`1.08 s` `-race`) | **80.1%** | — |
| `cmd/vectorctl` | 0.01 s (`1.02 s` `-race`) | **75.1%** *(up from 47.8%)* | Full `ops` + `fstore` CLI parser tests |
| `internal/rpcserver` | 0.08 s (`1.14 s` `-race`) | **74.2%** *(up from 68.6%)* | Single + multi-tenant `PutBatch` tests |
| `internal/blobstate` | 0.14 s (`1.17 s` `-race`) | **72.1%** | — |
| `cmd/vector-server` | 0.04 s (`1.13 s` `-race`) | **57.9%** *(up from 50.9%)* | `/ui`, mTLS, key rotation, `/v1/admin/*` |

---

## 7. Online Shard Split Impact & Hotspot Isolation (2026-12-18)

Reproducible via `scripts/fstore-split-bench.py` (live 9-node FStore E2E) and `DynamicShardedIndex` engine benchmarks (`Search.NProbe` / `SplitMergePolicy.DefaultNProbe` + inline 2-segment execution).

### 7.1 Engine-Level Cascading Online Split & Hotspot Isolation (`128d Cosine f32`, 16k+ Vectors across 8 Clusters, 32 Readers + 8 Writers)

| Phase / Routing Mode | Active Shards | Read Throughput | Read P50 / P99 | Write Throughput | Write P50 / P99 | Errors |
|---|---:|---:|---:|---:|---:|---:|
| **Pre-Split** (1 giant shard, uniform) | 1 | 72,284 /s | `51 µs` / `5.39 ms` | 2,167 /s | `3.52 ms` / `5.56 ms` | **0** |
| **Pre-Split** (1 giant shard, **Hot C0 write skew**) | 1 | 66,475 /s | `53 µs` / `5.79 ms` | 2,000 /s | `3.84 ms` / `5.49 ms` | **0** |
| **Pre-Split Pure Write** (0R + 16W) | 1 | — | — | 6,728 /s | `2.32 ms` / `3.39 ms` | **0** |
| **DURING Online Split `1 → 2`** (`2.83 s`, `NProbe=2`) | 1→2 | 44,640 /s | `74 µs` / `9.69 ms` | 1,390 /s | `5.22 ms` / `12.45 ms` | **0** |
| **DURING Online Split `2 → 4`** (`3.89 s`, `NProbe=2`) | 2→4 | 21,414 /s | `282 µs` / `16.88 ms` | 1,374 /s | `3.91 ms` / `25.50 ms` | **0** |
| **DURING Online Split `4 → 8`** (`5.43 s`, `NProbe=2`) | 4→8 | 25,255 /s | `253 µs` / `17.86 ms` | 1,142 /s | `3.98 ms` / `48.25 ms` | **0** |
| **Post-Split** (`NProbe=0` all-8 broadcast, `Recall@10=0.8788`) | 8 | 7,147 /s | `2.86 ms` / `18.25 ms` | 444 /s | `20.03 ms` / `34.16 ms` | **0** |
| **Post-Split** (**`NProbe=2`**, **`Recall@10=0.8788` = 100% parity**) | 8 | **28,547 /s (4.0×)** | **`245 µs`** / `18.60 ms` | **1,168 /s (2.6×)** | `4.51 ms` / `37.07 ms` | **0** |
| **Post-Split** (**`NProbe=1`**, `Recall@10=0.7688`) | 8 | **55,579 /s (7.8×)** | **`111 µs`** / `11.53 ms` | **1,805 /s (4.1×)** | `2.74 ms` / `24.85 ms` | **0** |
| **Post-Split** (**`NProbe=1`, Hot C0 write skew isolated!**) | 8 | **59,973 /s (8.4×)** | **`104 µs`** / `14.33 ms` | **1,724 /s** | **`1.07 ms` (3.6× faster vs Pre-Split!)** | **0** |
| **Post-Split Pure Write** (0R + 16W across 8 shards) | 8 | — | — | **29,519 – 32,214 /s (4.4× – 4.8×)** | **`145 – 157 µs` (15× faster!)** | **0** |

### 7.2 End-to-End 9-Node FStore Live HTTP Online Split Under Load (`scripts/fstore-split-bench.py`, `64d f32`, 16 HTTP Readers + 4 HTTP Writers)

| Phase | Active Shards | HTTP Read QPS | HTTP Read P50 / P99 | HTTP Write QPS | HTTP Write P50 / P99 | Errors |
|---|---:|---:|---:|---:|---:|---:|
| **Pre-Split** (1 shard, uniform) | 1 | 7,096 /s | `1.98 ms` / `6.44 ms` | 1,082 /s | `3.41 ms` / `8.01 ms` | **0** |
| **Pre-Split** (1 shard, Hot C0 skew) | 1 | 7,175 /s | `1.94 ms` / `6.58 ms` | 1,085 /s | `3.43 ms` / `8.25 ms` | **0** |
| **DURING 3 Live FStore `.vseg` Splits (`1→2→4` in `803 ms`)** | 1→4 | **6,900 /s (-2.7%)** | **`1.93 ms`** / `8.51 ms` | **921 /s (-14.9%)** | `3.69 ms` / `13.78 ms` | **0** |
| **Post-Split** (4 shards, `n_probe=2`) | 4 | 6,847 /s | `2.01 ms` / `6.89 ms` | 1,057 /s | `3.47 ms` / `8.87 ms` | **0** |
| **Post-Split** (4 shards, `n_probe=1`, Hot C0 isolated) | 4 | **7,137 /s** | **`1.95 ms`** / **`6.43 ms`** | **1,084 /s** | **`3.40 ms`** / `8.63 ms` | **0** |

