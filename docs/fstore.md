# FStore 存储后端

本适配基于 vecdb `c3bcc9b`，使用 FStore Go/C ABI SDK
`v0.0.0-20261210032741-040f0b168085`。运行时不需要 TiKV、PD、S3；vecdb 对外
API 保持不变，Go → CGO → `libfstore_c` → bRPC `baidu_std` 连接 FStore。
默认构建仍使用 TiKV，FStore 通过 `-tags=fstore` 启用。

## 事务边界：不需要跨 Shard 事务

| 数据 | route_key 事务域 | 提交方式 |
| --- | --- | --- |
| 普通 namespace 的 record、WAL、head、receipt、拓扑、owner/fence | 整个 namespace 一个组 | 单组条件原子批写 |
| 多租户 Collection 的 WAL、head、receipt、routing、checkpoint | 每个 Collection UUID 一个组 | 单组条件原子批写 |
| Tenant、Collection 名称目录、Collection GC 任务 | namespace 的 Catalog 组 | 单组条件原子批写 |
| 不可变对象索引、上传/删除 intent、对象前缀删除屏障 | 每个 Bucket 一个组 | 单组 CAS；Blob 数据分阶段操作 |
| `.vseg`、Checkpoint 内容 | 普通 Pool 的 Blob/Chunk | 写入 → Freeze/Finalize → 发布索引 |

不同 Collection 可以落在不同 FMeta Shard；同一个 Collection 内的 vecdb 分区
不再对应不同的底层事务分片。事务访问第二个组会返回 `ErrCrossRoute`，并禁止
后续 Commit，**不会把多组写入拆成多个部分成功的提交**。

Catalog 与数据不需要一起原子提交。创建时先记录 Catalog，再建立数据布局；已有
恢复逻辑可根据 Catalog 重建初始布局。删除时，Catalog 原子删除名称并记录独立于
名称的 GC job，然后：

1. 在 Collection KV 组写永久删除标记，阻止旧进程继续发布 WAL/Checkpoint。
2. 在对象组封闭 Collection 的对象前缀，阻止迟到上传；为已有对象记录 GC intent。
3. 删除 Blob，物理回收交给 FStore；每批最多删除 256 个 Collection KV。
4. 清理完成后删除 Catalog GC job。进程重启的 `CollectionManager.Load` 会继续任务。

名称复用会分配新 UUID，不影响旧 Collection 的清理。Catalog 删除检查持久化 UUID，
旧缓存不能删除同名新 Collection。

## 一致性与时钟

适配器的私有 route group 内保存一个事务 stamp。每次提交都比较旧 stamp，并在同一
`ConditionalWriteKV` 中更新 stamp 和全部用户 mutation。这既保护单 key CAS，也保护
缺失 key、范围幻读和多 key 的读改写。所有写入必须通过适配器，不能使用原生 SDK
直接写入 `vecdb-txn-v1/` 私有组。

每次 Scan 携带首次读取的 FStore group revision；分页、点读都校验相同版本。并发
修改导致可重试的 write conflict，不返回拼接的新旧数据。迭代器每页 128 条，有
read-your-writes；`Last/FirstKey/LastKey` 按原接口只看已持久化视图。

这不是历史 MVCC。长扫描在繁忙 Collection 上可能频繁冲突，调用者应丢弃本轮结果
并重新开始事务。每个批次最多 4088 个用户 mutation，并受 FMeta 条件写约 4 MiB
编码大小限制；超限直接失败，不分拆原子事务。

FStore 不提供 PD TSO。`StartTS` 中的物理时间仅用于超时调度和清理提示，不能证明
写权限。此后端关闭本地时间租约读、缓存 owner 路由、TiKV RawKV、packed WAL 和
commit-TS 上限优化。每次读检查当前 ownership；每次写检查并提交 fence/epoch。
旧请求在新 owner 提交后不能通过 stamp/guard CAS。时钟偏差仍可能影响故障判断的
及时性，但不允许旧 epoch 覆盖新 owner 的数据。

传输错误可能是未知提交结果。对同一个事务对象重新 Commit 使用完全相同的
request_id 和 batch；不能修改已提交过的事务。Repository 的用户 request_id receipt
与数据一起提交。CollectionManager 的 WAL head 必须等于待提交 LSN-1；未知提交后
不能盲目推进内存，需从持久化 WAL/receipt 恢复。多租户 CollectionManager 仍按单个
活动进程管理内存索引；此适配不把多个独立 Manager 变成自动同步缓存的多写服务。

## WAL、Blob 与回收

本版事务 WAL 存在 **FStore KV**，由 FHA 日志持久化；没有把它改成可续写的用户
Blob。WAL head、receipt 和记录仍可一次原子提交，因此不需要接管未关闭 Blob。
索引段和快照使用不可变 Blob，内存用量按读写块限制，不会为了上传而再复制完整文件。

Blob 上传先记录 intent，数据写完并 Finalize 确认长度后才发布 ready 索引；零字节
对象只需要 KV 元数据。对象名称不可覆盖，同内容重试可以成功，不同内容返回冲突。
删除先写逻辑 tombstone 与 GC intent，再请求 `DeleteBlob`；后台定期重试，重启仍能
继续。创建结果未知时保留 intent，避免遗漏晚到的创建。失败上传与未发布对象仍可通过
所属对象前缀清理。历史对象索引 tombstone 保留，数据文件遵循 FStore 的回收站策略。

Checkpoint 先原子发布引用和 routing，再按持久化 Checkpoint LSN 每批清理 256 条
WAL。中途崩溃只会留下多余 WAL，Load 会续清，避免一次 Checkpoint 删除数千条日志
超过条件写上限。现有 graph object GC 仍使用原有退役流程；多租户 Manager 的旧
Checkpoint 对象保留到所属 Collection 清理，不宣称新增了完整对象历史保留策略。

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
0 字节与跨 Chunk 对象、不可变上传与前缀删除；复用 vecdb 多租户恢复测试验证在线
Split、Checkpoint、WAL 尾部更新/删除、RBAC、幂等和查询一致性。随后在独立进程之间
杀 FMeta Leader、停 FServer，验证恢复后继续写及重启续清 GC。提供 server binary 时，
还通过 vecdb 自身 HTTP API 写入、Checkpoint、SIGKILL、重启后读取和搜索。

这是可运行的后端适配，不是 TiKV 的所有语义与性能的等价替换。一个大 Collection
仍受单 FMeta Shard 的容量和吞吐限制；长扫描冲突、内存 KV 容量及持续负载性能应在
实际数据规模下另行验收。
