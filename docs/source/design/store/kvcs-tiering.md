---
orphan: true
---

# Mooncake Store v0.3.14 的 KVCS 分层缓存设计

设计稿 · 基线 [v0.3.14（e1ea5d31）](https://github.com/kvcache-ai/Mooncake/tree/e1ea5d31bb5e46ff2df9f90e7c2fbaf52fcdee8c/mooncake-store) · 参考 [6585fea 的 KvcsManager](https://github.com/kvcache-ai/Mooncake/blob/6585fea6847aa555baf3c3f0bc313b0e20a8b86c/mooncake-store/include/storage/kvcs_manager.h#L26-L49)

**默认在内存写入成功后异步下沉，支持显式同步写。** 内存和 KVCS 独立淘汰，热点回迁保留 KVCS 副本。KVCS 故障时可单独隔离，恢复后直接使用原有副本。

## 1. 副本与职责

Mooncake 通过 `kvcs-lowlevel` 接入 `disk`，沿用单租户、单目标。假定所有 Client 看到的对象一致，查询命中表示对象已完整可读。

M 表示 MEMORY，K 表示已提交的 KVCS 副本。每个 key 最多一个逻辑 K，类型仍为 `ReplicaType::DFS`。

**K 没有 client owner。** `ObjectMetadata.client_id` 记录写入者，任务中的 client ID 标识执行者。[Client 下线](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L2641-L2653)不回收 K。即使所有 Client 重启，新 Client 接入同一 KVCS 后也能凭 Master 已提交的描述符读取 K。

| 组件 | 职责与边界 |
| --- | --- |
| `MasterService` | 统一管理 `ObjectMetadata`、对象锁、副本分配与提交、OpLog。 |
| `KvcsManager` | 从 Master 迁入容量监控，维护 KVCS 索引、待完成操作、任务队列和熔断状态。通过回调请求 Master 校验和提交。 |
| `KvcsWorker` | 仅在 KVCS Client 启动，独立线程批量执行下沉、回迁、清理和探测。复用 `DistributedStorageBackend` 和 SDK。 |

仅在 `UsesKvcs()` 时启用。复用 DFS 读路径，跳过本地 SSD 下沉调度，不依赖 `enable_offload`。普通 DFS、`LocalSsdManager`、`ClientTaskManager` 及其线程池保持原样。

## 2. 写入策略

单条和批量 Put、Upsert 共用策略。取消 [Client 强制请求 DFS 副本](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L582-L590)。默认 `dfs_replica_num=0` 只表示前台无需分配 K，Master 在首次提交 M 时独立决定下沉。显式请求 1 或开启同步模式时前台要求一个 K。

| 模式 | 提交流程 | 成功返回的含义 |
| --- | --- | --- |
| 默认异步 | 首次 `PutEnd` 时选一个有效 M，增加 `refcnt`，登记 `WRITE`。源内存所在 Client 后台写 K，成功后发布 K 并解除引用。 | M 已提交。下沉完成前若唯一数据源丢失，缓存可能丢失。 |
| 同步、显式要求 DFS 或纯 DFS 写 | 先登记 `WRITE`，再由前台写 K，全部要求的副本成功后一起提交。 | K 已提交。失败返回错误，不降级。 |

只有带 `WRITE` 的 M 需要下沉。重复提交、复制、回迁和淘汰 K 都不重新下沉。同名 Put 保持幂等。同步请求遇到已有 M 但无 K 时，等待同版任务或返回未就绪，避免[将已存在误报为同步成功](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L2106-L2111)。

### 不可变 KVCache 沿用 mc1

**同一存储命名空间内，同一个 key 始终对应相同内容**，包括 Upsert、删除后重建和切主重试。调用方对不同内容使用新 key。KVCS 查、写、读、删沿用 [`mc1:<hex(logical_key)>`](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/storage/distributed/kvcs/kvcs_driver.h#L25-L40)，保留原 DFS 描述符。已有 K 可直接复用，同名写发现长度或校验值冲突时拒绝。普通 DFS 的行为不变。

**允许已发出的旧删除导致一次缓存丢失。** 同名重建可能先命中旧 K，随后旧 `DELETE` 才完成。读到确定缺失时保留 M，仅剩 K 时返回 miss，由上层重算。`Exists` 命中后仍需处理 Get miss。尚未发出的旧删除和后续重试在重新登记 K 写入时取消。

### 先查后写

在 `KvcsDriver` 增加 `BatchQuery`，调用 `kvcs_ll_batch_query`。同步和异步共用 [KvcsObjectStorageAdapter::PutBatch](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_object_storage_adapter.cpp#L152-L175)，移除写前 `BatchDelete`。

| 同一目标上的查询结果 | 逐项处理 |
| --- | --- |
| `ok` | 复用已有对象，跳过写入。全命中时不调用 `BatchPut`。 |
| 确定的 `not_found` | 仅将缺失项送入 `BatchPut`，结果按原下标返回。 |
| 超时、不可用、返回数量异常 | 受影响项不写、不发布，按错误类型重试或失败。 |
| 查询后并发写入返回 `EEXIST` | 复查后按相同命中规则处理。 |

低层查询的 `total_size=0` 表示未提供长度，不据此判定缺失。

## 3. 独立淘汰与热点回迁

`KvcsManager` 为已发布的 K 维护一份 LRU 索引，含逻辑 key、副本 ID、最近命中时间和窗口计数。随 K 发布和移除更新，覆盖仅有 K 的对象。[DRAM 索引](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/metadata/lease_eviction_index.h#L60-L65)和 `KeySlot` 布局不变。

`KvcsManager` 周期调用 `kvcs_ll_mp_stat()`，只取 `index == mountpoint_index` 的一行。默认用 `index=0` 的全池汇总计算水位（`used_bytes / total_bytes`），不累加明细或其他节点的统计。缓冲区不足时按 `count_out` 扩容重试。调用失败、匹配行缺失或重复、总容量为零或已用量超过总容量时，容量视为未知。

| 触发条件 | 副本变化 | 约束 |
| --- | --- | --- |
| DRAM 淘汰 | M + K → K，或 M → 移除对象 | 复用内存回收逻辑，跳过被下沉任务引用的源副本。 |
| KVCS 超过高水位 | M + K → M，或 K → 移除对象 | 按冷到热回收到低水位。容量未知时暂停，扣除已安排的释放量，避免重复淘汰。 |
| K 实际读取成功，默认 60 秒内命中 2 次 | K → M + K | 无可用 M、无在途回迁且内存水位和配额允许时，分配临时 M。目标 Client 从 K 读取完整对象，校验成功再发布 M。 |

淘汰前在对象锁下复核副本 ID、读租约、对象级硬软 pin、引用和分组规则。回迁期间保护 K，失败仅回收临时 M。只统计前台成功读取 K 的次数，排除 Exists、查询副本、搬运及探测。

只有明确的单对象缺失才按读取时的 Master `view_version` 和副本 ID [清理 K 元数据](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L5293-L5310)，不再发物理删除。将 [KVCS_NAMESPACE_NOT_FOUND](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capi_driver.cpp#L77-L86) 归为服务异常。

### 重要 key 的 DFS soft-pin

[v0.3.14 的对象级 soft-pin](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L165-L188) 同时影响内存和 [KVCS 淘汰](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L449-L455)。保留其语义，另给写入方一个只保护 K 的选项 `ReplicateConfig.dfs_soft_pin_ttl_ms`。

- 默认不加保护。正值随 `WRITE` 传递，首次发布 K 时开始计时。`KvcsManager` 在 K 的 LRU 条目上记录到期时间。读取、重复 Put、回迁均不续期。到期后按普通 K 参与淘汰。
- KVCS 先按 LRU 淘汰普通 K，仍需回收时才按 `allow_evict_soft_pinned_objects` 决定是否淘汰保护期内的 K。M 可独立淘汰，回迁得到的 M 不继承 DFS soft-pin。
- 该选项只影响水位淘汰。重要 key 如需确认下沉成功，可同时选同步写。显式 Remove、已发出的旧删除和后端丢失仍可能使 K 消失。

## 4. 任务与并发

新增批量 RPC `ExchangeKvcsTasks`。Worker 周期上报完成结果、命中、故障统计及可接收字节数，Master 返回任务和熔断状态。空闲时也轮询。启用熔断时，状态过期或本节点退避按隔离处理，控制和探测继续。

- 每个 key 每个方向只允许一个有效任务。调度和提交时核对 Master `view_version`、熔断代次、任务 ID、执行者和源、目标副本 ID。KVCS 前台 Start 返回分配标识，单条和批量 End、Revoke 逐项回传校验。迟到回调不能修改新分配。
- 限制任务数、字节数和源内存占用时间。执行者退出可换同版有效源重试。队列满或重试耗尽时保留 M、记录降级并清理未提交的写入。
- 对象锁内登记和校验，锁外做 I/O、等待日志。超时只撤销提交资格，确认在途访问结束或被隔离后才复用缓冲区。

## 5. 独立熔断

Master 统一控制 KVCS 读路由和任务调度。**断开 KVCS 时保留已提交的 K**，无需扫描或改写副本。Client 在 SDK 调用前检查本地熔断状态，防止已缓存的描述符绕过隔离。控制通道保持运行。

| 状态 | 行为与转换 |
| --- | --- |
| 正常 `CLOSED` | 按 EFC 节点统计。10 秒内至少 20 次调用且失败率达到 50% 时本节点退避。过半活跃节点异常才全局熔断，单节点按本机判断。低流量辅以探测。 |
| 隔离 `OPEN` | 停止 KVCS 业务 I/O，冷却 10 秒后进入半开。人工隔离时探测只报告状态。 |
| 探测 `HALF_OPEN` | 轮选节点，按业务相同的 `mountpoint_index` 写入专用 key、读回比对、删除。单次超时 1 秒，连续 3 轮通过后恢复，失败重新冷却。 |

计入超时、连接失败、服务或挂载点不可用。排除正常 miss、参数错误和容量不足。若探测仅因满盘写失败，先验证读和清理能力，释放空间后再试写。

| 隔离期间 | 业务语义 |
| --- | --- |
| Get、Exists、批量查询 | 优先使用 M。仅有 K 时对外表现为缓存 miss，内部标记为熔断跳过，不清理 K。 |
| 异步写 | 新写只提交 M。对仅有 K 的同名写，成功提交 M 后才返回成功，原 K 保留。 |
| 同步或纯 DFS 写 | 快速返回 `DFS_SERVICE_UNAVAILABLE`。 |
| 后台任务 | DRAM 淘汰照常。暂停 K 淘汰和回迁，撤销未完成的后台下沉，安全解除引用。 |
| Remove | 先提交逻辑删除和 `DELETE`，延后物理删除。恢复时只执行仍有效的删除。 |

恢复时先放开读取、处理积压删除并刷新容量，再限速恢复下沉及回迁。隔离期间新写的 M 不做全量补写。

## 6. Master HA 与 OpLog

沿用 `PUT_END` 记录变更后所有已提交副本，最后一个副本移除时写 `REMOVE`。待完成操作表按逻辑 key 保存当前 `WRITE` 或 `DELETE`、操作标识和相关副本 ID。操作标识仅用于区分新旧请求，不参与 KVCS key 编码。

申请 DFS soft-pin 时，`WRITE` 记录请求的 TTL，发布 K 后 `PUT_END` 和快照保存绝对到期时间。切主按剩余时间恢复，移除 K 时清除。原[对象级 soft-pin](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/docs/source/design/store/mooncake-store.md#L435-L449) 仍只在运行时生效。

用 [OrderedOpLogWriter::CommitBatch](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/include/ha/oplog/ordered_oplog_writer.h#L90-L108) 原子提交对象和操作表的变化，同一 key 按序生效。

| 事件 | 对象状态 | 待完成操作 |
| --- | --- | --- |
| 异步写入获准下沉 | M | 登记 `WRITE`，同时取代旧 `DELETE` |
| 同步写入开始 | 保留原已提交状态 | 同上 |
| 下沉或同步写成功 | 发布 K 和其他已完成副本 | 清除对应 `WRITE` |
| 写入放弃或最后一个源 M 确认丢失 | 不发布 K，按剩余副本更新对象 | 可能已有物理对象且无有效 K 时转 `DELETE`，否则清除 `WRITE` |
| M + K 淘汰 M，或 K 回迁完成 | K 或 M + K | 无 |
| K 淘汰或 Remove | 剩余副本或删除 | 对移除的 K 登记 `DELETE`，在途写按取消处理。 |
| 物理删除完成，确认无迟到写 | 不变 | 清除对应 `DELETE` |

### 提交与回收

- **写前持久化 `WRITE`，删前持久化副本移除和 `DELETE`。** 取消 Client [按逻辑 key 直接删除](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/client_service.cpp#L3899-L3905)。仅在 KVCS + OpLog 下改变 [Put 返回时机](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L5635-L5647)，异步等 M 和获准的 `WRITE` 持久化，同步等含 K 的提交持久化。日志失败不确认成功、不提前释放资源。
- 仅在移除和清理可恢复后解除 [OpLog 下禁用 KVCS 淘汰的限制](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/master_service.cpp#L8005-L8008)。删除每次派发前复核操作标识，已有 K 或新 `WRITE` 时禁止旧删除重试。确认无在途写后，已不存在也视为成功。
- SDK 写超时后，迟到写可能在删除后重建孤儿对象。无法确认旧写结束或已被后端隔离时，保留清理记录并告警，不能凭一次查询缺失销账。

### 主备切换

备机重放对象及操作表，两者一起进快照，按完整批次截断日志。任务队列、热度、执行者及自动熔断计数不持久化。

1. 新主恢复已提交副本，重建 K 索引。自动模式先探测，人工隔离继续生效。
2. 有效异步 `WRITE` 按先查后写规则恢复。确认缺失时等待同一分配的 M 重新挂载后重试。恢复期限随 `WRITE` 保存，切主不重置。
3. 未提交的同步写、到期仍无法恢复的写按放弃处理。恢复连通后继续有效的 `DELETE`。未完成的回迁由后续命中重新触发。

## 7. 配置、升级与验收

以下为建议新增配置。容量监控沿用现有 DFS 配置，默认高水位 90%、低水位 70%、每 5 秒检查一次。

| 配置 | 默认值 | 生效范围 |
| --- | --- | --- |
| `MOONCAKE_KVCS_MOUNTPOINT_INDEX` | `0` | Master 主备和 Client 统一使用一个 `uint32`，通常无需设置。查、写、读、删、探测和容量选行共用。 |
| `MOONCAKE_KVCS_SYNC_WRITE` | `false` | Client。开启后等待 K 提交。 |
| `MOONCAKE_KVCS_MAX_PENDING_TASKS` | `16384` | Master。下沉与回迁共用的排队及执行中任务数上限。 |
| `MOONCAKE_KVCS_MAX_PENDING_BYTES` | `2147483648`（2 GiB） | Master 限制上述任务的总字节数。mooncake client 限制单次拉取的字节数。两端独立读取，单次额度应能容纳最大对象。 |
| `MOONCAKE_KVCS_MAX_TASKS_PER_BATCH` | `32` | Master。一次 `ExchangeKvcsTasks` 最多返回的任务数。 |
| `MOONCAKE_KVCS_READ_WINDOW` | `8` | mooncake client。一次批量读取可同时下发的 SDK 子批次数，范围 0–256，0 或 1 串行。 |
| `MOONCAKE_KVCS_WRITE_WINDOW` | `8` | mooncake client。一次批量写入可同时下发的 SDK 子批次数，范围 0–256，0 或 1 串行。 |
| `MOONCAKE_KVCS_GET_WORKERS` | `8` | 每个 KVCS SDK 客户端的 GET worker 数，非负整数，0 使用 SDK 默认值。 |
| `MOONCAKE_KVCS_SET_WORKERS` | `8` | 每个 KVCS SDK 客户端的 SET worker 数，非负整数，0 使用 SDK 默认值。 |
| `MOONCAKE_KVCS_PROMOTION_THRESHOLD` | `2` | Master。设为 0 关闭回迁。 |
| `MOONCAKE_KVCS_PROMOTION_WINDOW_SEC` | `60` | Master。命中统计窗口。 |
| `MOONCAKE_KVCS_CIRCUIT_BREAKER` | `off` | Master。默认关闭熔断，`auto` 自动隔离和恢复，`force_open` 强制隔离。支持运行时切换，主备使用同一配置。 |

任务总数、总字节数和每批任务数在初始化时读取，环境变量接受十进制正整数（uint64）。零或非法值会告警并使用默认值。Master 的 `--kvcs_max_pending_tasks`、`--kvcs_max_pending_bytes`、`--kvcs_max_tasks_per_batch` 设为正值时优先于对应的环境变量。为减少突发写入时跳过的下沉任务，默认队列从 4,096 个任务、512 MiB 扩大到 16,384 个任务、2 GiB。积压期间可能占用更多源内存。

读写请求按 `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` 拆分，任一子批次完成后立即补发。一次 `BatchGet` 或 `BatchPut` 内的子批次共用截止时间，排队时间也计入超时。只有一个子批次或读取目标内存重叠时串行执行。写窗口只作用于写前查询确认缺失的对象。

读写窗口各用独立线程池。为让 SDK 并行处理已提交的子批次，GET 和 SET worker 默认数均从 1 增至 8，线程数和共享内存需求随之增加。两项均设为 1 可恢复原来的 worker 数量。

Master 主备和 Client 在 KVCS 初始化时共用同一挂载点索引解析函数。未设置取 0，非法值返回 `INVALID_PARAMS`，KVCS 初始化失败。

用单个 `uint32_t` 替代 `KvcsEfcTarget`，移除[挂载点 JSON 和 YAML 解析](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_efc_target.cpp#L12-L45)，保留 EFC socket 配置。[Driver](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capi_driver.cpp#L395-L403) 和[容量查询](https://github.com/kvcache-ai/Mooncake/blob/v0.3.14/mooncake-store/src/storage/distributed/kvcs/kvcs_capacity_provider.cpp#L21-L38) 均接受 0。目标日志和容量匹配只用索引，移除 `mountpoint_id` 参数。

升级时如需沿用非零索引，显式设置原值。同一存储目标沿用 `mc1`，无需迁移数据。主备和 Client 均支持新协议与日志后再启用。旧 Client 仍可能写前删除，不可混用。写入新日志后不能直接回滚到旧 Master。

| 验收场景 | 必须观察到的结果 |
| --- | --- |
| 不设索引、显式设 0、指定非零索引 | 前两者均用 0，水位只取全池汇总。非零值原样传给 SDK 并用于选行。缺行时暂停水位淘汰。 |
| 批量中同时有已存在、缺失和查询失败的 key | 只有缺失项进入写请求，写前删除次数为零。超时重试、并发冲突不重复发布。 |
| 延迟 KVCS、队列饱和、重启全部 Client | 异步 Put 不等待 KVCS，同步写不降级。已提交 K 可读，任务引用最终释放。 |
| 分别压满两层，再并发读取热点 K | 两层独立回收，仅有 K 也可淘汰。同一轮命中只触发一次回迁，后续命中 M。 |
| 同时写入普通 key 和仅设 DFS soft-pin 的重要 key | 重要 key 的 M 可淘汰，K 优先保留。读、回迁和切主不延长 TTL，到期后恢复普通优先级。 |
| 同名重建后旧删除才完成 | 旧任务不再重试，旧回调不能修改当前元数据。若 K 实际丢失，保留 M 或返回 miss，禁止再次物理删除。 |
| 自动熔断、强制隔离及恢复 | 单点不影响健康节点。全局隔离无误删，空闲 Client 持旧描述符也不访问 K，恢复不扫描补写。 |
| 在写入、发布、删除的持久化边界切主，注入迟到回调 | 旧请求无法提交或撤销新分配，未完成清理可从快照和 OpLog 恢复。 |
| 关闭 KVCS 或压满 KVCS 队列 | 非 KVCS 读写、SSD 下沉、普通 DFS、COPY/MOVE、节点下线和 HA 回归通过。 |

监控查询跳过写入数、实际写入量、积压字节和最长等待时间、降级次数、回迁与淘汰结果、熔断状态、探测结果和待删除量。
