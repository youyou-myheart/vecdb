# FStore 存储后端

[FHA 选主模式](fstore-fha.md) 支持使用 FHA 复制日志写入者和 Blob 根目录，业务 WAL 继续写 Blob。以下介绍兼容的 KV 根模式。

默认 FStore 构建使用 Go/C ABI SDK
`v0.0.0-20261210032741-040f0b168085`。运行时不需要 TiKV、PD、S3；vecdb 对外
API 保持不变，Go → CGO → `libfstore_c` → bRPC `baidu_std` 连接 FStore。
默认构建仍使用 TiKV，FStore 通过 `-tags=fstore` 启用。

## Blob 日志与内存状态

FStore 后端现在使用 [Blob 状态日志](blob-state.md)。普通数据 WAL、Collection WAL、
Graph entry/payload、记录、业务幂等回执和 Catalog/GC 状态统一进入 Blob，随后 apply
到有序内存状态。FMeta KV 保存每个日志域的写入者、根 Blob 索引以及分配期间的临时名称。
业务批次提交不调用 `ConditionalWriteKV`。选主和 Checkpoint 发布新根时才需要 CAS。

| 数据 | 隔离域 | 持久化方式 |
| --- | --- | --- |
| 普通 namespace、Graph、Catalog、协调状态 | namespace | Blob mutation batch → 内存 apply |
| 多租户 Collection 的 WAL、head、receipt、routing | Collection UUID | 独立 Blob 日志域 |
| 对象索引、上传/删除 intent、前缀屏障 | Bucket | 独立 Blob 日志域 |
| `.vseg`、业务 Checkpoint、日志状态 Checkpoint 正文 | 普通 Pool | 不可变 Blob |
| 日志域的写入者 epoch、根 Blob、peer 地址 | 对应 FMeta route group | 仅选主/Checkpoint 换代时 CAS |
| 日志段与状态快照的临时名称 | 独立的 `vecdb-alloc-v1/<域摘要>` | 分配前登记，确认引用或回收后删除 |

现有业务批次接口保留，用于内存版本校验和一次原子 apply；它不代表每次请求执行
一个远程 KV 事务。每批最多 4088 个 mutation、32 MiB 编码；一个批次允许分成多个
Blob Append，但只有完整记录写成功并 apply 才确认。跨域仍拒绝，不拆成部分成功。

每个域由一个 vecdb 写入者处理，其他进程通过内部 gRPC 转交请求。普通模式继续
使用原有 mutationGroup 聚合积压请求（32 条、2 MiB），不等待凑批。读和分页校验
同一内存版本；版本变化返回冲突，不能拼接新旧快照。`Last` 仍只看已提交视图。
索引同步在写入者的一次内存读取中取得日志回收水位、尾序号和一页事件，避免并发写入
造成这三项版本不一致。不同页之间保留连续性检查和压缩水位检查。普通批量写也在
一次读取中获取最新记录、请求回执和日志尾，提交时仍会核对版本。

接管使用 KV CAS 安装新 epoch，然后从旧根开始关闭所有可达 Blob、恢复完整批次，
最后才允许新主服务。新 segment 必须先在旧 segment 写入 NEXT 链接，才能接收
业务数据。关闭 Blob 会持久化 closing 并禁止新分配 Chunk；旧进程不能绕过被封住
的日志链继续确认写入。该隔离依靠存储关闭边界，不依赖跨机器时钟同步。

Append 失败可能已写入完整记录。当前 writer 会停止，恢复后用相同 request_id
返回原结果，或重做未完整写入的记录。内部批次回执保留 24 小时，业务 request_id
回执沿用业务自身的保留规则。完整记录校验和错误会中止恢复；仅封闭日志的未完整
末尾记录可丢弃。普通 Blob 的全部副本成功要求及 Freeze quorum 均未降低。

Checkpoint 记录当前 Blob 帧边界偏移并取得 COW 状态和回执视图，后台流式写 Blob；期间新写
更新新视图，删除在后续日志中保留 DELETE。Checkpoint 完成后安装新根，恢复入口
变为 Checkpoint + 切点偏移之后的日志。仅此新根持久化后才回收旧前缀；GC 重试列表
记录在新根 Blob。对象上传/删除、Catalog 删除仍使用原有可恢复 intent/墓碑流程，
这些 intent 现在也写 Blob。

TiKV/PD 的时间戳、RawKV 和 packed WAL 特有捷径仍在此后端关闭。多租户
CollectionManager 的业务内存索引仍要求单活动管理者；共享日志写入者并不自动使
多个独立 Manager 的 ANN 缓存同步。

**格式兼容性**：此版本默认使用新的 Blob 格式。发现旧 KV namespace/Bucket 会明确
拒绝打开，不把它当空库，不删除旧数据。旧数据需要使用下文的离线工具导入。
新旧二进制不能混合访问同一私有 route group。原 TiKV 后端未改变。

## 旧版 FStore KV 离线导入

工具只处理 vecdb 旧版 FStore 私有域。先备份，核对原来的 Pool、namespace 和
Bucket，停止所有访问这些域的 vecdb 实例和后台任务。共享 Bucket 时须同时停掉
相关实例。工具无法从 namespace 推断 Bucket，也不能隔离仍在运行的旧写入者。

```sh
go build -tags=fstore -o ./fstore-migrate ./cmd/fstore-migrate
./fstore-migrate -master "$FSTORE_MASTER" -pool "$FSTORE_POOL" \
  -namespace "$NAMESPACE" -bucket "$FSTORE_BUCKET"
```

默认只检查。确认源数据、待迁移域数与总字节数，保持停写，再执行同一命令加
`-apply`。写入块默认 65536 字节，可用 `-block-bytes` 指定，不能超过 Chunk 容量。

1. 分页预检 namespace，按 Catalog 的活动集合和待 GC 集合发现各 Collection。
   验证事务标记、路由前缀和 Bucket 索引类型。无法从 Catalog 找到的孤立域不在导入范围。
2. 每个域在同一个源版本上流式生成快照，关闭后按正常恢复路径读回，并比较有序键值的
   SHA-256。验证需要容纳单个域的内存。对象正文沿用原 Blob，仅迁移它们的索引和意图记录。
3. 检查源版本、旧事务标记和根不存在条件。按 Collection、Bucket、namespace 顺序
   发布。Bucket 旧格式没有事务标记，最后一次版本检查到发布之间须保持离线。
4. 中断后保持停写，原参数重跑。已发布的域会跳过，跨域没有原子提交。
   namespace 已发布时工具直接结束。成功后只启动新版，核对向量、日志游标和对象读取。
   旧 KV 键原样留存，此后不再跟随新写更新，不能用于直接回滚。工具不自动清理旧键。

## 构建与运行

需要 Linux、CGO、C++20 构建的 FStore SDK 及其 bRPC 动态库。先在 FStore 中构建并
安装 `libfstore_c`，把其依赖目录加入动态库搜索路径。例如：

```sh
export CGO_ENABLED=1
export CGO_CFLAGS="-I/opt/fstore/include/fstore"
export CGO_LDFLAGS="-L/opt/fstore/lib -Wl,-rpath,/opt/fstore/lib"
export LD_LIBRARY_PATH="/opt/fstore/lib:/opt/brpc/lib:${LD_LIBRARY_PATH}"
go build -tags=fstore -o vector-server ./cmd/vector-server

export STORAGE_BACKEND=fstore
export FSTORE_MASTER=127.0.0.1:8100
export FSTORE_POOL=vecdb
export FSTORE_BUCKET=vecdb-objects
export FSTORE_WRITE_BLOCK_BYTES=65536
# 多机部署必须给 peer 配置其他 vecdb 节点可访问的地址。
# 默认 127.0.0.1:0 仅适合本机进程间联调。
export FSTORE_JOURNAL_LISTEN=0.0.0.0:18191
export FSTORE_JOURNAL_ADVERTISE=192.0.2.10:18191
export DATA_BACKEND=txn
export NAMESPACE=demo/default
export DIMENSION=3
export API_TOKEN=replace-with-a-real-secret
./vector-server
```

Pool 必须预先创建并绑定普通 Space，Chunk 大小不得小于 `FSTORE_WRITE_BLOCK_BYTES`
（默认 64 KiB，最大 8 MiB）。FHA 内部日志仍由 FStore 自动使用 metaspace。
没有启用 `fstore` build tag 时选择此后端会明确报错。不会自动迁移已有 TiKV/S3 数据。

## 验证

```sh
go test ./...
go test -race -tags=fstore -c -o /tmp/vecdb-fstore.test ./internal/vector
go build -tags=fstore -o /tmp/vector-server-fstore ./cmd/vector-server
VECDB_FSTORE_SERVER_BINARY=/tmp/vector-server-fstore \
  python3 scripts/fstore-onebox.py ../FStore /path/to/fstore-build \
  /tmp/vecdb-fstore.test /tmp/vecdb-fstore-results
```

onebox 使用 5 FServer、3 FMeta、1 FMaster、2 个用户 Shard，实际验证：CAS 竞争、
范围幻读、分页冲突、两组落在不同 Shard、拒绝跨组部分提交、receipt、owner fencing、
普通模式 16 并发写的连续 WAL / 不同数据读回 / 同 request_id 并发去重、
0 字节与跨 Chunk 对象、不可变上传与前缀删除；复用 vecdb 多租户恢复测试验证在线
Split、Checkpoint、WAL 尾部更新/删除、RBAC、幂等和查询一致性。随后在独立进程之间
杀 FMeta Leader、停 FServer，验证恢复后继续写及重启续清 GC。提供 server binary 时，
还通过 vecdb 自身 HTTP API 写入、Checkpoint、SIGKILL、重启后读取和搜索。

这是可运行的后端适配，不是 TiKV 的所有语义与性能的等价替换。一个大 Collection
仍受其单日志写入者的 CPU、内存及 Blob 吞吐限制；长扫描冲突和持续负载性能应在
实际数据规模下另行验收。
