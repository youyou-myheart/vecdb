# 用 FHA 管理 Blob 日志写入者

新集群启动时，vecdb 使用 FSTORE_MASTER 向 FMaster 解析应用组的全局 Shard ID。首次设置 FSTORE_FHA_BOOTSTRAP 注册组并初始化 128 位 PaxosRoot，重启和备节点只查已注册的组。同一组所有节点须使用相同的组名和投票节点顺序。

开启后，每个 FStore Pool 使用一组 FHA 选出 vecdb 日志写入者。每个 vecdb 进程持有轻量的目录状态机。只有当选节点加载并服务各域的 Blob 日志和内存状态。其他进程从本地 FHA 获取转发地址，直接把请求发给写入者。

| 数据 | 位置 | 何时修改 |
|---|---|---|
| 写入者进程 ID、peer 地址、配置代数和选主任期 | FHA 目录，五副本 metaspace | 新主接管 |
| namespace、Collection、Bucket 的根 Blob ID 和写入代次 | 同一 FHA 目录 | 该任期首次打开域、异常恢复或发布 Checkpoint |
| 业务 WAL、Graph entry/payload、回执、Catalog、业务状态快照和不可变对象 | 普通 Pool 的 Blob | 原有业务路径 |
| 分配中的日志段和快照名称 | FHA 目录，按域保存 | 创建前登记，确认链接或清理后移除 |
| 域绑定 | FMeta KV | 域首次绑定 |

FHA 负责 Blob 日志写入者的选主、根目录和分配登记。集群模式中 Master、Worker 调度及业务分区的租约仍按原逻辑处理。单 Pool 的日志写入者集中在一台 vecdb 上，各域继续独立加锁和恢复。此模式没有为多个独立 ANN 缓存增加同步协议。

## 构建与启动

当前需要带有 `ProposeInTermAsync` 和 `ReadTerm` 的 FStore Go SDK 和配套的 `libfstore_c.so`。仓库中的 `go.work.fstore` 供两个仓库在同一父目录时使用，普通构建继续使用 go.mod 中的已发布依赖。先按 [FStore 构建说明](fstore.md#构建与运行) 安装 SDK、配置 CGO 和 bRPC 库路径，再从 vecdb 根目录构建。

```sh
export GOWORK="$PWD/go.work.fstore"
go build -tags='fstore fha' -o vector-server ./cmd/vector-server
```

沿用原来的 FSTORE_MASTER、FSTORE_POOL、FSTORE_BUCKET、NAMESPACE 等设置。每个进程配置自己的、可从其他进程访问的 FSTORE_JOURNAL_ADVERTISE 地址。所有参与者使用顺序相同的五个独立 FServer 地址。该组以 Pool 名的 SHA-256 确定，固定使用元数据 PG 的初始布局，暂不跟随 FMaster 在线迁移或替换投票成员。

```sh
# 仅为地址示例。生产部署使用五个独立的 FServer。
export FSTORE_FHA_VOTERS=192.0.2.1:8200,192.0.2.2:8200,192.0.2.3:8200,192.0.2.4:8200,192.0.2.5:8200
# 首次建组时只在一个进程上执行一次
FSTORE_FHA_BOOTSTRAP=true ./vector-server
# 其他进程及后续重启
./vector-server
```

没有配置 FHA 选项时沿用 KV 根模式。配置了 FHA 但缺少构建标签、票数不足或未建组时拒绝服务，不回退到 KV 竞选。不要把 Bootstrap 放入自动重启配置。应用的 peer 地址必须位于可信内部网络。

## 从已有 Blob 日志域切换

1. 备份并停止同 Pool 的所有旧写入者和后台任务，包括共享 Bucket 的进程。早期纯 KV 格式先按 [离线导入](fstore.md#旧版-fstore-kv-离线导入) 升级为 Blob 日志格式。
2. 配置一致的 FSTORE_FHA_VOTERS。在需要接管已有域的候选节点设置 `FSTORE_FHA_ADOPT=true`。首次建组仅在指定节点额外设置 `FSTORE_FHA_BOOTSTRAP=true`。
3. 各域在首次访问时独立切换。写入者用一次 FMeta CAS 把旧根替换成绑定记录，记录目录实例 ID 和首次恢复用的旧根。若此时崩溃，下一任可从绑定继续。没有 Adopt 的节点拒绝自动导入未绑定的旧根。新域直接创建绑定。
4. 在所有目标域都完成切换后移除 Adopt。已绑定的域拒绝旧版 KV 客户端继续当选，也拒绝其他目录接管。关闭 FHA 配置不能回滚已绑定的数据。绑定中的旧指针仅用于第一次发布，不跟随日常写入更新。

## 确认点和故障恢复

- FHA 选出主节点后，主节点以当前 `(ConfigEpoch, Slot)` 发布进程 ID 和地址。备节点只使用已回放的地址作路由提示。转发携带目标任期，接收者校验本地身份、任期和租约。peer 网络错误不能授权本地抢主。
- 同一进程再次当选也要重新打开域。先写带旧根指针的新 Blob HEADER，再按任期提交 FHA 目录更新。随后封闭旧链，按 Checkpoint、切点、NEXT 和完整 CRC 帧恢复，复核当前根后才提供服务。空闲域按需恢复。
- 业务请求在获得域锁后校验当前租约和任期，提交仍按原协议完整追加 Blob 再执行内存 Apply，返回前再次校验。跨任期的结果会被丢弃。失败可能已经留下完整帧，应使用同一 request_id 和参数重试。新主会通过原有回执去重。
- 目录快照格式为 v2，包含当前写入者、根和未决候选名称。分配登记和清除都由创建该操作时的任期保护。接管前只复制本域候选名称。新根发布、旧链封闭并回放、复核当前根后，保留该时刻的可达集合。后台再查 Blob ID，清理未引用候选。创建结果未知时保留登记。
- 已绑定且已发布根的域接管无需访问用户 KV。Blob 创建、封闭和列举 Chunk 仍依赖 FMeta。遇到明确的 NOT_LEADER，会重新发现主节点并从 20 ms 开始退避，间隔上限 250 ms，最多重试 16 次。创建复用相同名称和 request_id，追加不参与此重试。
- 业务 Checkpoint 和可回收清单仍写 Blob。目录每累计 512 条元数据变更尝试执行一次自身的 Checkpoint，受 SDK 单份 64 MiB 快照限制。慢快照会占用该组的 owner 线程。
- 不切段、不打快照的普通业务写不会增加目录的应用 LSN。FHA 自身仍有选举记录和空闲心跳。五副本 3/5 确认只用于元数据，用户 Blob 的追加和封闭规则保持原样。

## 并发读和批量提交

- 已就绪的域只在查找当前引擎时短暂持有槽位读锁。取到引擎后先释放槽位，再获取引擎锁。同一域只启动一个恢复任务。恢复 I/O 期间释放槽位锁，各本地请求按自己的 deadline 等待。即使首个请求取消，节点仍会完成恢复。替换前停用旧引擎。旧请求进入引擎后再次校验停用标记和任期。
- 点查、范围扫描和日志窗口共享引擎读锁，读取相同版本的数据。写入、切段、克隆快照和发布新根仍使用独占锁。慢写和长扫描仍可能相互等待。
- 访问本地业务状态前后通过 `ReadTerm` 检查原生租约和任期，并与目录中已发布的写入者核对。正常命中时不用排队查询完整 Status。维护线程仍用 Status 获取 LSN 和检查点进度，FHA 组内状态机继续由固定线程访问。
- 普通向量更新在同一进程、同一 WAL 的队列内聚合。具体边界见 [Blob 日志](blob-state.md#写入者和多进程)。

## 验证

```sh
export GOWORK="$PWD/go.work.fstore"
go test -race -tags='fstore fha' ./internal/blobstate ./internal/vector ./cmd/vector-server
go test -race -tags='fstore fha' -c -o /tmp/vecdb-fha.test ./internal/vector
go build -tags='fstore fha' -o /tmp/vector-server-fha ./cmd/vector-server
VECDB_TEST_FHA=1 VECDB_FSTORE_SERVER_BINARY=/tmp/vector-server-fha \
  python3 scripts/fstore-onebox.py ../FStore ../FStore/build \
  /tmp/vecdb-fha.test /tmp/vecdb-fha-results
```

使用未创建过的输出目录。onebox 启动 5 FServer、3 FMeta 和 1 FMaster。额外场景检查旧根接管、业务写不增加 FHA 目录 LSN、快照与尾部重放、双进程暂停和恢复、重启后的记录读取。其余兼容性用例保留原 KV 根模式。

在 FHA 联调命令上增加 `VECDB_FHA_FAILBACK_FAULT=step` 或 `VECDB_FHA_FAILBACK_FAULT=kill`，可在 vecdb 切回时分别触发两个 Shard 主动退主或终止一台 FMeta。脚本并发发起 8 次首读，检查每个请求一次返回正确向量，并继续验证重启。
