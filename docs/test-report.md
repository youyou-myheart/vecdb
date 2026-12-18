# `vecdb + FStore` 综合测试、高可用演练与性能验证报告

本文档汇总 `vecdb` 与 `FStore` 最新版本的**单元测试覆盖率、竞态与内存安全检查、管控运维验收、混沌故障演练（Chaos & Failover）、端到端读写与追平性能极限、768 维量化/混合检索基准、以及在线分片分裂（Split）与热点隔离**全量实测结果与复现入口。

> 详细压测参数与历史版本基线对比另见 [docs/fstore-perf-baseline.md](fstore-perf-baseline.md)。

---

## 1. 测试环境与版本基线

| 项目 | 配置 / 版本 |
|---|---|
| **测试日期** | 2026-12-18 |
| **`vecdb` 版本** | `04c83a7`（`main`） |
| **`FStore` 版本** | `22e18ee`（`main`，`Release -O3`） |
| **运行环境** | 8 vCPU ARM64 Ubuntu 24.04 Lima VM（`vecdb-linux`，Apple Silicon `vz` + `virtiofs`，12 GiB RAM） |
| **FStore 真实集群拓扑** | 9 节点进程：5 × `chunk_server`（3 副本 `fdatasync`）+ 3 × `fmeta`（2 Raft Shards）+ 1 × `fmaster`（FHA），4 MiB Chunk，17 PGs |

---

## 2. 单元测试、竞态检测与覆盖率矩阵

经 P0 → P1 → P2 测试体系优化后，全库共 **135+ Go 测试文件、510+ Go 测试用例、Python SDK/MCP/备份测试套件及 C++ 原生测试**，全部纳入 GitHub Actions CI（[.github/workflows/fstore-ops-ci.yml](../.github/workflows/fstore-ops-ci.yml)）：

| 模块 / 测试集 | 执行耗时 | 语句覆盖率 | 竞态 / 安全门禁 | 结果 |
|---|---:|---:|---|---|
| `internal/ann`（C++ HNSW 绑定 & mmap） | 0.11 s（`-race` 1.13 s） | **88.0%** | Go `-race` + C++ ThreadSanitizer (`scripts/native-check.sh`) | **PASS** |
| `sdk/go`（路由感知 Go 客户端） | 0.04 s（`-race` 1.08 s） | **80.1%** | Go `-race` | **PASS** |
| `internal/vector`（核心引擎 510+ 用例） | **4.38 s** *(优化前 10.45 s，**提速 2.39×**)* | **75.3%** | 核心子集 `-race` + CI 全量回归 | **PASS** |
| `cmd/vectorctl`（CLI 含 `ops` / `fstore` 49 组表驱动用例） | 0.01 s（`-race` 1.02 s） | **75.1%** *(优化前 47.8%)* | Go `-race` | **PASS** |
| `internal/rpcserver`（含单/多租户 `PutBatch`） | 0.08 s（`-race` 1.14 s） | **74.2%** *(优化前 68.6%)* | Go `-race` | **PASS** |
| `internal/blobstate`（FStore Blob 状态机 & 指标） | 0.14 s（`-race` 1.17 s） | **72.1%** | Go `-race` + `-tags="fstore fha"` | **PASS** |
| `cmd/vector-server`（`/ui`、`/v1/admin/*`、mTLS、Key 轮换） | 0.04 s（`-race` 1.13 s） | **57.9%** *(优化前 50.9%)* | Go `-race` + `-tags="fstore fha"` | **PASS** |
| `sdk/python/tests/test_admin_and_mcp.py` | 0.52 s | HTTP/Admin SDK + MCP JSON-RPC 2.0 全链路 | Bearer 鉴权 + 多租户 Header 校验 | **3/3 PASS** |
| `scripts/test_vecdb_backup.py` | 0.64 s | 分页导出 + 批量恢复 + `--verify` + **SHA-256 篡改拒绝** | 1 字节损坏防恢复校验 | **PASS** |
| `FStore` C++ `admin_http_test` (`ctest -R ^admin_http$`) | < 0.01 s | 嵌入式 Admin HTTP JSON/401/400/8 线程并发/审计 | Release `-O3` 断言宏 `REQUIRE` | **PASS** |
| `FStore` C++ `metaspace_qos_test` + 全量 `ctest -L unit`（59 项） | 11.91 s | `MetaspaceQoS` 快速通道抢占、防饥饿并发 `fdatasync` 限流、独立 `--meta-dir` 旁路、`FMeta` 防抖超时及全量 59 项 C++/Go SDK 单测 | Release `-O3` + `fmeta_onebox` / `named_space_onebox` | **59/59 PASS** |

---

## 3. 联合可观测性与管控运维端到端验证 (`scripts/fstore-ops-verify.py`)

在真实 9 节点 FStore + `vector-server-fha` + `vectorctl` 上执行 5 阶段全链路管控验证：

| 阶段 | 验证内容 | 结果 |
|---|---|---|
| **Stage 1/5** | 9 节点 FStore 集群拉起，全组件开启嵌入式 `--admin-listen` 与 Bearer 鉴权 | **PASS** |
| **Stage 2/5** | 直连 `fmaster` / `fmeta` / `chunk_server` 验证 `/healthz`、`/readyz`、Prometheus `/metrics` 与动态限流 `/v1/ops/traffic` | **PASS** |
| **Stage 3/5** | `vectorctl ops overview`、`partitions`、指定分片 `sync` / `checkpoint`、`vecdb` Prometheus 指标抓取 | **PASS** |
| **Stage 4/5** | 运行时热配置 `PATCH /v1/admin/config`（动态调整 `default_ef_search`、慢日志阈值、合批参数）与只读维护模式写拦截（HTTP 503 `ErrReadOnly`） | **PASS** |
| **Stage 5/5** | `vectorctl fstore` 联合运维（FServer Drain/Undrain/Traffic、FMeta Drain、Recovery Pause/Resume、Probe）+ `vecdb` 与 `FMaster` 双端结构化审计日志核对 | **PASS** |
| **Web Console & PITR** | `/ui` 内置运维台（HTTP 200 免登录静态壳 + `/v1/admin/*` 严格鉴权）、`scripts/vecdb-backup.py` 导出/SHA-256 校验/幂等恢复、`mcp_server.py` 实时 stdio 检索 | **PASS** |

---

## 4. 混沌工程与高可用故障演练 (`scripts/fstore-chaos-verify.py`)

在持续写入与查询负载下对 9 节点 FStore + `vecdb` 注入进程强杀故障：

| 场景 | 故障注入方式 | 核心验证指标 | 结果 |
|---|---|---|---|
| **Scenario 1** | 持续写入中 `SIGKILL` 强杀 1 台活跃 FServer (`chunk_server`) | 3 副本 PG 自动降级容错，前端读写 0 中断、数据 0 丢失 | **PASS** |
| **Scenario 2** | 持续元数据分配/封存中 `SIGKILL` 强杀 FMeta Raft Leader | 剩余 FMeta 节点秒级重新选主，`FinalizeBlob` / `CreateBlob` 自动重试收敛 | **PASS** |
| **Scenario 3** | 满载写入后 `SIGKILL` 强杀 `vector-server-fha` 并立即拉起新实例 | FHA 租约接管 + FStore Blob WAL 精确回放，**RPO = 0（已确认写入 0 丢失），RTO ≈ 3.3 s** | **PASS** |
| **Scenario 4** | 3 节点 `vecdb` 集群（`CLUSTER_MODE=1 REPLICAS=2`）强杀承载分片的 Worker | 副本自动故障转移接管，读写请求 **0 停机平滑切换** | **PASS** |

---

## 5. 端到端读写极限与停写后 HNSW 追平测试 (`scripts/fstore-perf-limits.py`)

### 5.1 单分区无节流读性能极限（`PARTITIONS=1`，10,000 × 128d `f32`，128 并发，0 错误）

| 场景 | 实测峰值 QPS | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| `fstore+grpc`: Primary Point Get（FStore 状态机点查） | **180,778 QPS** *(历史峰值 191,130)* | `535 µs` | `1.82 ms` | `3.33 ms` |
| `fstore+grpc`: Primary Filtered-Exact（属性过滤精确检索） | **109,266 QPS** *(历史峰值 118,618)* | `934 µs` | `2.85 ms` | `5.11 ms` |
| `fstore+http`: Primary Filtered-Exact | **94,203 QPS** | `1.02 ms` | `3.69 ms` | `5.62 ms` |
| `fstore+grpc`: Primary ANN Search (`ef=64`) | **61,818 QPS** *(历史峰值 68,564)* | `1.84 ms` | `4.52 ms` | `7.34 ms` |
| `fstore+http`: Primary ANN Search (`ef=64`) | **56,669 QPS** | `2.18 ms` | `4.79 ms` | `6.79 ms` |

### 5.2 8 分区峰值持久化写极限 & 停写后最后一条记录 ANN 可见耗时（3 副本 `fdatasync`，连续三轮共 936,829 条 0 错误）

| 5 秒突发写场景 (`PARTITIONS=8`, `FSTORE_PARTITION_DOMAINS=true`) | 索引模式 | 持久化写吞吐 | 停写后 `Point Get` | 最后一条记录 **ANN 可见** | **8/8 分片全部追平** |
|---|---|---:|---:|---:|---:|
| `PutBatch x256`（热点 4096 key） | **Sync HNSW + `MetaspaceQoS`** | **`83,067 writes/s`**（P50 `139.2 ms`） | 即时 (`383 µs`) | `4.35 s` | `4.41 s` |
| `PutBatch x256`（热点 4096 key） | **`HNSW_GROWING_FLAT=true`** | **74,698 writes/s** *(峰值 86,467)* | 即时 (`3.62 ms`) | **`716 ms`（快 6.1×）** | **`716 ms`** |
| `PutBatch x256`（100% 唯一新向量） | **Sync HNSW + `MetaspaceQoS`** | **`72,580 writes/s`**（P50 `152.7 ms`） | 即时 (`484 µs`) | `11.81 s` | `11.81 s` |
| `PutBatch x256`（100% 唯一新向量） | **`HNSW_GROWING_FLAT=true`** | **48,725 writes/s** *(峰值 55,101)* | 即时 (`313 µs`) | **`676 ms`（快 17.5×）** | **`676 ms`** |
| `Single Put 512w`（100% 唯一新向量） | **Sync HNSW + `MetaspaceQoS`** | **`27,492 writes/s`**（P50 `12.3 ms` / P99 `60.4 ms`） | 即时 (`338 µs`) | `1.66 s` | `1.71 s` |
| `Single Put 512w`（100% 唯一新向量） | **`HNSW_GROWING_FLAT=true`** | **21,797 writes/s** | 即时 (`893 µs`) | **`448 ms`（快 3.7×）** | **`448 ms`** |

---

## 6. 768 维二值量化（BQ）与混合检索（BM25 + RRF + 富过滤）基准

基于 8 核 ARM64 并行实测（`go test -run=^$ -bench="BenchmarkTrack2" -benchmem -benchtime=2s ./internal/vector`）：

| 维度与场景 | 向量编码体积 | 压缩比 | Recall@10 | 并行单次耗时 | 进程内并行吞吐 |
|---|---:|---:|---:|---:|---:|
| 768d `QuantF32` (`f32`) | 3,072 B | 1× | ≥ 0.99 | `12.13 µs/op` | **~82,427 QPS** |
| 768d `QuantSQ8` (`sq8`) | 776 B | **4.0×** | ≥ 0.98 | `22.04 µs/op` | **~45,372 QPS** |
| 768d `QuantBQ` (`bq` 1-bit POPCNT + 精排) | **96 B** | **32.0×** | **≥ 0.90** | `29.79 µs/op` | **~33,564 QPS** |
| 128d `DenseANN`（5,000 文档） | 512 B | 1× | ≥ 0.99 | `4.34 µs/op` | **~230,521 QPS** |
| 128d `RichFilterClauses`（`in` + `gte` + `lte` 范围过滤） | — | — | — | `68.05 µs/op` | **~14,695 QPS** |
| 128d `PureBM25`（懒加载 + `RWMutex` 并发读） | — | — | — | `70.62 µs/op` | **~14,160 QPS** *(较 Mutex 提速 6.56×)* |
| 128d `HybridRRF`（Dense ANN + BM25 加权 RRF 融合） | — | — | — | `83.77 µs/op` | **~11,937 QPS** *(较 Mutex 提速 5.61×)* |

---

## 7. 在线分片分裂（Online Split）影响与热点隔离验证 (`scripts/fstore-split-bench.py`)

### 7.1 引擎级连续 7 次在线级联分裂（`1 → 2 → 4 → 8` 分片，32 读 + 8 写持续压测）
- **全程零错误**：7 次在线 `.vseg` 构建、mmap 挂载、双写（Dual-Dispatch）与原子切流期间，读写错误数均为 **0**。
- **并发写热点消除**：16 并发纯写吞吐从分裂前 1 个热点分片的 `6,728 writes/s`（P50 `2.32 ms`）提升至分裂后 8 个分片的 **`29,519 – 32,214 writes/s`（提速 4.4×~4.8×，P50 降至 `145 µs`）**。
- **`NProbe` 质心剪枝与读写热点物理隔离**：
  - `NProbe=2` 拿到与全 8 分片广播**完全相同的 `Recall@10 = 0.8788`**，同时混合读吞吐从 `7,147/s` 提升 **4.0×** 至 **`28,547/s`**（读 P50 从 `2.86 ms` 降至 **`245 µs`**）。
  - `NProbe=1` 在写流量 100% 集中轰击热点簇 `C0`、读流量查询其余簇 `C1..C7` 时，读吞吐达 **`59,973/s`（P50 `104 µs`）**，且热点簇 `C0` 自身的写 P50 从分裂前的 `3.84 ms` 降至 **`1.07 ms`（快 3.6×）**。

### 7.2 真实 9 节点 FStore 端到端 HTTP 在线分裂实测
- 16 HTTP 读 + 4 HTTP 写持续压测下，连续执行 3 次 FStore `.vseg` 在线分裂（`1 → 2 → 4`，单次 `163 ~ 390 ms`，总耗时 `803 ms`）：
  - **全程 HTTP 读写 `err = 0`**；
  - 分裂进行中 HTTP 读 QPS 仅从 `7,096/s` 微降至 **`6,900/s`（仅波动 2.7%）**，读 P50 保持 **`1.93 ms`** 不变；
  - 分裂完成后立即恢复至 **`7,137/s`（读 P50 `1.95 ms`）** 与 **`1,084 writes/s`（写 P50 `3.40 ms`）**。

---

## 8. 一键复现命令清单

```bash
# 1. Go 核心竞态单测与全量引擎单测
CGO_ENABLED=1 go test -race -count=1 ./internal/ann ./internal/blobstate ./internal/rpcserver ./cmd/vector-server ./cmd/vectorctl ./sdk/go
CGO_ENABLED=1 go test -count=1 ./internal/vector

# 2. Python SDK / MCP / PITR 备份恢复单测
python3 -m unittest discover -s sdk/python/tests -p 'test_admin_and_mcp.py' -v
python3 -m unittest discover -s scripts -p 'test_vecdb_backup.py' -v

# 3. 768d 量化与混合检索基准
go test -run=^$ -bench="BenchmarkTrack2" -benchmem -benchtime=2s ./internal/vector

# 4. 真实 9 节点 FStore 联合运维、混沌演练、读写追平极限与在线 Split 压测（Linux / vecdb-linux VM）
python3 scripts/fstore-ops-verify.py /path/to/FStore "$HOME/build-fstore" /tmp/vector-server-fha /tmp/vectorctl
python3 scripts/fstore-chaos-verify.py /path/to/FStore "$HOME/build-fstore" /tmp/vector-server-fha
python3 scripts/fstore-perf-limits.py /path/to/FStore "$HOME/build-fstore" /tmp/vector-server-fha /tmp/vecdb-e2ebench /tmp/vecdb-catchupbench
python3 scripts/fstore-split-bench.py /path/to/FStore "$HOME/build-fstore" /tmp/vector-server-fha
```
