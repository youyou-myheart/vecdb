# FStore Blob 状态日志

业务写的确认点为：校验内存版本及条件 → Blob 完整追加 → 内存 apply → 返回。
不再以一次 FMeta KV 事务作为业务写确认点。`internal/blobstate` 是不依赖 CGO 的
日志/FSM/接管实现，`internal/vector/fstore_journal.go` 提供 FStore 存储适配。

FHA 模式的选主、租约、目录和升级流程见 [FHA 选主模式](fstore-fha.md)。下文的 KV 根查询与选主只适用于默认模式，两种模式共享相同的业务 Blob 帧格式和恢复逻辑。

## 地址、格式与路由

每个新建逻辑域的 FMeta route group 只保存 `\0vecdb/blob-state-v1`，包含 format、epoch、
owner、peer address、根 Blob seq_id。namespace 和 Collection 沿用原隔离域，Bucket
单独一域。根位置变更仅发生于选主和 Checkpoint 的写入者换代。离线导入的域保留旧键，
后续只读根索引。临时分配名称隔离在单独的 route group。

日志帧为 `VBS1 | uint32 payload_length | uint32 CRC32C | payload`，整数小端序。
payload 使用 Go gob 编码，最大 32 MiB。帧类型有 HEADER、MUTATION、NEXT、
SNAPSHOT_ROWS 和 SNAPSHOT_END。格式属于 vecdb 内部，不能作为跨语言通用存储协议。
修改格式须升级版本并实现兼容读取，不能只调整 Go 类型后覆盖历史数据。

MUTATION 带连续 revision、批次 request_id、参数摘要、条件结果和 Put/Delete 列表。
参数摘要用独立的版本化、带长度边界的 SHA-256 编码，不依赖 gob 类型描述；不存在
条件用 HasExists/Exists 两个值表达，避免 nil 与 false 在 peer 编码中混淆。
一个批次跨多次 Blob Append 时，途中崩溃不会 apply 一半；只恢复 CRC 正确的完整帧。
NEXT 是父段最后一条记录，指向已经写好 HEADER 的子段；子段在 NEXT 成功前不能
确认业务请求。父段关闭后继续在子段追加，不会每条记录创建 Blob。

## 写入者和多进程

普通向量写入按进程内的 WAL 前缀聚合。空闲启动时首条和调度前已经入队的请求一起提交。
上批提交的请求数加上提交期间的排队数用于估计近期并发量，最多 32 条。持续单写、空队列、
达到目标、达到 2 MiB 预算或关闭时不再等候。超过 2 ms 没有提交时，忽略上次并发量。
有并发且未达到目标时，每批最多设置一次 250 微秒的定时器。达到目标或关闭会提前唤醒，
实际等待受系统调度影响。单条超预算请求仍按原有规则单独处理。

批内按入队顺序处理 revision、request_id 和条件冲突。开始提交前跳过已取消请求，
提交中的单个调用取消不会中止其他请求。仍在整个日志帧持久化并应用后确认。
此策略不合并不同前缀的写入，不影响 FHA 内部提案队列。

同域只有一个内存 FSM 写入者。其他进程通过 vecdb 内部 gRPC peer 转交版本读取、
扫描和提交；FStore SDK 到 FMaster/FMeta/FServer 仍使用原生 bRPC baidu_std。
默认 peer 监听回环随机端口，多机配置 `FSTORE_JOURNAL_LISTEN` 和
`FSTORE_JOURNAL_ADVERTISE`。peer 是受信内部接口，当前不含公网认证/TLS。

读取当前根使用 FMeta 强读，不用本地时钟推断 lease。每次操作依据最新根路由，
peer 再确认自己仍是当前 owner。普通提交在串行 owner 内检查版本和条件；成功追加
之后才发布新的内存版本。原业务事务接口成为内存批次接口，不使用跨 Shard 2PC。

当前 owner 不可达时，候选者先创建含旧根指针的新根 HEADER，再对 KV 根做 CAS。
CAS 胜出不等于已经可服务：必须关闭并恢复旧根及全部可达后继，最后再次验证自己
仍拥有根。恢复期间 peer 显式返回恢复中，调用者等待；业务 RPC 超时还需通过独立
存活探测确认对端不可达，避免把在线 I/O 排队误判成进程死亡。失败或新的竞选会使本轮停止。关闭链时旧写入者可能仍有在途请求：已写
成功的完整帧会恢复；未完成末帧不会 apply；被封住的段不能再链接后继。

候选根尚未发布时，遇到副本不可用可以清理该根、重新选 PG，最多尝试 8 次。
已发布日志写失败则先关闭/恢复，再以原 request_id 核对是否提交；绝不原地盲重放
Append。全部路径仍要求正常 Blob 写的所有副本成功。

读的线性化点位于读取根与读取内存状态的调用区间。接管后的新请求不会读取旧
owner；与接管重叠的旧请求可以排在接管前。Append 失败使 writer poisoned，随后
必须经历接管/关闭/恢复，不能直接续写不确定的尾部。

## Checkpoint 与 GC

默认段目标 64 MiB，累计追加约 256 MiB 后后台 Checkpoint。块大小仍受用户 Space
Chunk 容量限制，默认每次 Append 64 KiB。可通过 FStoreOptions 调整阈值。

1. 记录当前 Blob 的帧边界偏移 cut、revision R，克隆两棵 COW 有序树。
   从内存引用清单复制可回收的段 ID 和未完成删除项，切点没有网络 I/O，无需回读旧日志。
2. 在线操作继续修改新树；后台按约 256 KiB 状态批次、512 条回执批次写快照。
3. 写 SNAPSHOT_END，关闭并验证快照 Blob 的最终长度。
4. 在锁外准备含 snapshot/cut/GC 列表的新根。发布和关闭旧活动段期间串行，
   cut 所在段和上传期间的切段仍可达。上传期间新增的字节保留在下一轮快照预算中。
5. 只有新根成功 CAS 后，旧日志前缀和旧快照才可删除。删除失败不影响快照有效性，
   新根保留重试 ID，恢复或下一轮 Checkpoint 继续处理。

快照恢复必须看到完整 END；不能像活动日志一样忽略未完整快照。删除不从旧树回填：
cut 偏移后的 DELETE 在恢复时覆盖旧快照。日志不因业务 Prune 删除而立即回收，必须先
有包含该删除结果的已发布状态快照。
恢复读取以最多 256 KiB 缓冲合并逐帧小读，按已确认的 Chunk 长度定位到 cut。
Chunk 内部短读会报错，不能当作日志末尾。恢复发现可达 ID 同时出现在回收列表时中止。

新日志段和快照执行 Create 前，先登记单次使用的名称。KV 根模式写到
`vecdb-alloc-v1/<SHA256(domain)>`，FHA 模式随目录复制并纳入目录快照。链接或换根明确成功后清除名称，明确失败时
先删除候选 Blob。应答丢失时保留名称。下一任写入者在发布新根前记录候选集，确认新根、
封闭并恢复旧链、复核当前根后，再区分已引用和无引用的候选。已引用的仅清除标记，
无引用的才调用 DeleteBlob。普通业务写不产生分配标记。

内部批次去重保留 24 小时；过期回执由 Checkpoint 清理。业务 request/<id> 等回执
是普通状态内容，由业务层自身决定保留时间。这里不擅自缩短业务幂等契约。

## 当前边界

- 内存后端；每个域的状态仍需放入内存，尚未提供 RocksDB 后端。
- Checkpoint 序列化在后台，但正常日志切段和最终换根仍有短暂串行 I/O；不承诺零停顿。
- 只回收有分配标记、可解析成 Blob ID 的候选。旧版未登记的孤儿无法自动识别。
  如果解析不到名称，Create 可能仍在途，保留标记待下次接管再查，少量空标记可能长期存在。
- 普通日志无副本成功要求下降。节点故障导致新 Blob 不能达到原有写入要求时，
  新主不会提前服务。选主 CAS 成功不能替代 Blob 数据面的可用性条件。
- 旧 KV 格式使用 [fstore-migrate 离线导入](fstore.md#旧版-fstore-kv-离线导入)，禁止混用。

## 验证

`go test -race ./internal/blobstate` 覆盖转交、隔离、版本冲突、重复 request_id、
受控 Append 结果不确定、坏帧、快照并发删除与多次恢复。内存 Storage 的短写是
受控模型注入，不是对真实 pwrite 行为的推断。

真实数据面使用 `scripts/fstore-onebox.py`，应同时验证原业务测试、原始 FMeta
route group 只有根索引、Blob 日志重启读回和 Checkpoint/接管后的继续追加。
